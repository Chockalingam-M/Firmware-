"""
Continuous Modbus Monitor + MQTT Publisher
- Run full discovery once at startup -> save node_discovery.json
- Loop forever: read device list from node_discovery.json
- Poll each device in order, publish JSON to MQTT topic "modbus/devices"
- All 72 devices polled within a 2-minute cycle
- Offline devices publish an offline status payload instead
"""
import ipaddress, json, subprocess, socket, time, uuid, struct
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import netifaces
from pymodbus.client import ModbusTcpClient
import paho.mqtt.client as mqtt

PING_TIMEOUT = 1
SOCKET_TIMEOUT = 1
MAX_THREADS = 100
PORT = 502
NODE_MIN = 1
NODE_MAX = 247

CYCLE_SECONDS = 120          # total time budget for one full round of all devices
MQTT_BROKER_HOST = "localhost"
MQTT_BROKER_PORT = 1883
MQTT_TOPIC = "modbus/devices"
MQTT_CLIENT_ID = f"modbus_monitor_{uuid.uuid4().hex[:8]}"

NODE_DISCOVERY_FILE = "node_discovery.json"

with open("register_requirements.json") as f:
    requirements = json.load(f)


def get_network_info():
    for iface in netifaces.interfaces():
        if iface == "lo": continue
        try:
            addrs = netifaces.ifaddresses(iface)
            if netifaces.AF_INET in addrs:
                info = addrs[netifaces.AF_INET][0]
                return info["addr"], info["netmask"]
        except Exception:
            pass
    return None, None


def ping_host(ip):
    try:
        r = subprocess.run(["ping", "-c", "1", "-W", str(PING_TIMEOUT), str(ip)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return ip if r.returncode == 0 else None
    except:
        return None


def discover_hosts(network):
    hosts = [str(h) for h in network.hosts()]
    active = []
    with ThreadPoolExecutor(max_workers=MAX_THREADS) as ex:
        futs = [ex.submit(ping_host, h) for h in hosts]
        for f in as_completed(futs):
            r = f.result()
            if r: active.append(r)
    return sorted(active, key=lambda x: tuple(map(int, x.split("."))))


def check_port(ip):
    s = socket.socket()
    s.settimeout(SOCKET_TIMEOUT)
    try:
        if s.connect_ex((ip, PORT)) == 0:
            return ip
    finally:
        s.close()
    return None


def discover_modbus(active):
    out = []
    with ThreadPoolExecutor(max_workers=MAX_THREADS) as ex:
        futs = [ex.submit(check_port, ip) for ip in active]
        for f in as_completed(futs):
            r = f.result()
            if r: out.append(r)
    return sorted(out, key=lambda x: tuple(map(int, x.split("."))))


def scan_nodes(ip):
    nodes = []
    sock = None
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(SOCKET_TIMEOUT)
        sock.connect((ip, PORT))

        transaction_id = 1
        for unit in range(NODE_MIN, NODE_MAX + 1):
            try:
                packet = (
                    transaction_id.to_bytes(2, "big") +
                    b"\x00\x00" +
                    b"\x00\x06" +
                    bytes([unit]) +
                    b"\x03" +
                    b"\x00\x00" +
                    b"\x00\x01"
                )
                sock.sendall(packet)
                response = sock.recv(1024)

                if len(response) >= 7:
                    returned_unit = response[6]
                    if returned_unit == unit:
                        print(f"{ip} -> Node {unit}")
                        nodes.append(unit)

                transaction_id += 1
            except socket.timeout:
                continue
            except Exception:
                continue
    except Exception:
        pass
    finally:
        if sock:
            sock.close()

    return {
        "ip": ip,
        "port": PORT,
        "active_nodes": nodes
    }


def decode_ascii(registers):
    text = ""
    for reg in registers:
        text += chr((reg >> 8) & 0xFF)
        text += chr(reg & 0xFF)
    return text.replace("\x00", "").strip()


def decode_value(type_name, registers):
    if type_name == "ascii":
        return decode_ascii(registers)
    elif type_name == "uint16":
        return registers[0]
    elif type_name == "uint32":
        return (registers[0] << 16) | registers[1]
    elif type_name == "block":
        return registers
    elif type_name == "mode":
        raw = registers[0]
        return (raw >> 8) & 0xFF
    return registers


def decode_float(registers, index):
    """
    Decodes a 32-bit float from two consecutive 16-bit registers,
    starting at the given index within the registers list.
    Same approach as the working Masibus EM2140 script.
    """
    return struct.unpack(
        ">f",
        struct.pack(
            ">HH",
            registers[index],
            registers[index + 1]
        )
    )[0]


def detect_ups(client, node):
    try:
        result = client.read_holding_registers(address=1003, count=7, device_id=node)
        if result.isError():
            return False, None
        manufacturer = decode_ascii(result.registers)
        if manufacturer != "":
            return True, manufacturer
        return False, None
    except:
        return False, None


def detect_energy_meter(client, node):
    try:
        result = client.read_input_registers(address=0, count=2, device_id=node)
        if result.isError():
            return False
        return True
    except:
        return False


def read_ups_registers(client, node):
    device_cfg = requirements["UPS"]
    data = {}

    for reg in device_cfg["registers"]:
        if device_cfg["function_code"] == 3:
            result = client.read_holding_registers(address=reg["address"], count=reg["count"], device_id=node)
        else:
            result = client.read_input_registers(address=reg["address"], count=reg["count"], device_id=node)

        if result.isError():
            data[reg["name"]] = None
            continue

        data[reg["name"]] = decode_value(reg["type"], result.registers)

    return data


def read_energy_meter_registers(client, node):
    """
    Reads the Energy Meter using the same 2-block approach as the
    working Masibus EM2140 script: one block read for measurements
    (address 0, count 88) and one block read for runtime (address 300,
    count 7). Each named field is then decoded from the relevant block
    using its index, as defined in register_requirements.json.
    """
    device_cfg = requirements["Energy Meter"]
    blocks_cfg = device_cfg["blocks"]
    fields_cfg = device_cfg["fields"]

    block_data = {}

    for block in blocks_cfg:
        result = client.read_input_registers(
            address=block["address"],
            count=block["count"],
            device_id=node
        )

        if result.isError():
            block_data[block["block_name"]] = None
        else:
            block_data[block["block_name"]] = result.registers

    data = {}

    for field in fields_cfg:
        registers = block_data.get(field["block"])

        if registers is None:
            data[field["name"]] = None
            continue

        if field["type"] == "float32":
            data[field["name"]] = round(decode_float(registers, field["index"]), 4)
        elif field["type"] == "uint16":
            data[field["name"]] = registers[field["index"]]
        else:
            data[field["name"]] = registers[field["index"]]

    return data


def build_energy_meter_report(data):
    """
    Mirrors build_ups_report() in structure: takes the decoded data dict
    from read_energy_meter_registers() and produces a flat report dict
    for the MQTT payload.
    """
    frequency = data.get("Frequency")
    power_factor = data.get("Power Factor")
    voltage_l1 = data.get("Voltage L1")
    current_l1 = data.get("Current L1")
    active_power = data.get("Active Power")
    eb_energy = data.get("EB Energy")
    dg_energy = data.get("DG Energy")
    source = data.get("Power Source")
    power_interrupts = data.get("Power Interrupts")

    if source is None:
        power_source = "Unknown"
    elif source == 0:
        power_source = "EB Running"
    elif source == 1:
        power_source = "DG Running"
    else:
        power_source = f"Unknown ({source})"

    report = {
        "frequency": f"{frequency} Hz",
        "power_factor": power_factor,
        "voltage_l1": f"{voltage_l1} V",
        "current_l1": f"{current_l1} A",
        "active_power": f"{active_power} W",
        "eb_energy": f"{eb_energy} kWh",
        "dg_energy": f"{dg_energy} kWh",
        "power_source": power_source,
        "power_interrupts": power_interrupts
    }

    return report


def build_ups_report(data):
    manufacturer = data.get("Manufacturer ID")
    if not manufacturer:
        manufacturer = "Unknown"

    input_phase = data.get("Input Phase")
    if input_phase is None:
        input_phase = -1

    if input_phase == 1:
        phase_text = "Single Phase"
    elif input_phase == 2:
        phase_text = "Two Phase"
    elif input_phase == 3:
        phase_text = "Three Phase"
    else:
        phase_text = "Unknown"

    output_rated_va = data.get("Output Rated VA")
    if output_rated_va is None:
        output_rated_va = 0

    report = {
        "manufacturer": manufacturer,
        "input_phase": input_phase,
        "phase_text": phase_text,
        "output_rated_va": output_rated_va
    }

    r = data.get("UPS Working Status")

    if r is None:
        report["status_available"] = False
    else:
        report["status_available"] = True

        line_voltage = r[0] / 10.0
        input_frequency = r[1] / 10.0
        output_voltage = r[2] / 10.0
        output_frequency = r[3] / 100.0
        output_current = r[4] / 100.0
        output_load = r[5] / 10.0

        battery_voltage = r[8] / 10.0
        temperature = r[10] / 10.0

        ups_status = r[11]
        battery_runtime = r[22]

        ups_failed = (ups_status >> 4) & 1

        report["line_voltage"] = f"{line_voltage} V"
        report["input_frequency"] = f"{input_frequency} Hz"
        report["output_voltage"] = f"{output_voltage } V"
        report["output_frequency"] = f"{output_frequency }Hz"
        report["output_current"] = f"{output_current}A"
        report["output_load"] = f"{output_load}%"
        report["battery_voltage"] = f"{battery_voltage }V"
        report["temperature"] = temperature
        report["ups_status"] = ups_status
        report["battery_runtime"] = f"{battery_runtime}min"
        report["ups_failed"] = bool(ups_failed)

    mode_code = data.get("UPS Mode")

    mode_lookup = {
        0x42: "Battery Mode",
        0x43: "Converter Mode",
        0x44: "Shutdown Mode",
        0x45: "ECO Mode",
        0x46: "Fault Mode",
        0x4C: "Line Mode",
        0x50: "Power On Mode",
        0x53: "Standby Mode",
        0x54: "Battery Test Mode",
        0x59: "Bypass Mode"
    }

    if mode_code is None:
        ups_mode = "Unknown"
    else:
        ups_mode = mode_lookup.get(mode_code, f"Unknown (0x{mode_code:02X})")

    report["ups_mode"] = ups_mode

    return report


def identify_devices(device):
    ip = device["ip"]
    port = device["port"]

    client = ModbusTcpClient(ip, port=port)

    if not client.connect():
        return device

    identified_nodes = []

    for node in device["active_nodes"]:
        info = {
            "node_id": node,
            "device_type": "UNKNOWN",
            "manufacturer": None,
            "registers": None
        }

        is_ups, manufacturer = detect_ups(client, node)

        if is_ups:
            raw_registers = read_ups_registers(client, node)

            info["device_type"] = "UPS"
            info["manufacturer"] = manufacturer
            info["registers"] = None
            info["ups_report"] = build_ups_report(raw_registers)

        elif detect_energy_meter(client, node):
            info["device_type"] = "Energy Meter"
            info["manufacturer"] = "Masibus"

        identified_nodes.append(info)

    client.close()

    return {
        "ip": ip,
        "port": port,
        "devices": identified_nodes
    }


def run_discovery_and_save():
    """
    Runs the full discovery pipeline once and writes node_discovery.json.
    Same steps as the original script's main(), reused here for startup.
    """
    ip, mask = get_network_info()

    if not ip:
        print("No network")
        return None

    net = ipaddress.IPv4Network(f"{ip}/{mask}", strict=False)

    print("Scanning", net)

    active = discover_hosts(net)
    print("Active IPs:", len(active))

    modbus = discover_modbus(active)
    print("Modbus IPs:", len(modbus))

    raw_devices = []
    with ThreadPoolExecutor(max_workers=min(MAX_THREADS, len(modbus) or 1)) as ex:
        futures = [ex.submit(scan_nodes, ip) for ip in modbus]
        for f in as_completed(futures):
            raw_devices.append(f.result())

    devices = []
    with ThreadPoolExecutor(max_workers=min(MAX_THREADS, len(raw_devices) or 1)) as ex:
        futures = [ex.submit(identify_devices, d) for d in raw_devices]
        for f in as_completed(futures):
            devices.append(f.result())

    result = {
        "scan_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "network": str(net),
        "total_active_ips": len(active),
        "total_modbus_devices": len(modbus),
        "devices": devices
    }

    with open(NODE_DISCOVERY_FILE, "w") as fp:
        json.dump(result, fp, indent=4)

    print(f"Discovery complete. Saved to {NODE_DISCOVERY_FILE}")
    return result


def flatten_device_list(discovery_data):
    """
    Builds a flat, ordered list of (ip, port, node_id, device_type, manufacturer)
    from node_discovery.json so the continuous loop can poll them in order.
    """
    flat = []
    for entry in discovery_data.get("devices", []):
        ip = entry["ip"]
        port = entry["port"]
        for dev in entry.get("devices", []):
            flat.append({
                "ip": ip,
                "port": port,
                "node_id": dev["node_id"],
                "device_type": dev.get("device_type", "UNKNOWN"),
                "manufacturer": dev.get("manufacturer")
            })
    return flat


def poll_single_device(mqtt_client, device_meta):
    """
    Connects to one device's IP, polls its single node based on device_type,
    builds the MQTT payload, and publishes it. Publishes an offline payload
    on any failure.
    """
    ip = device_meta["ip"]
    port = device_meta["port"]
    node_id = device_meta["node_id"]
    device_type = device_meta["device_type"]
    manufacturer = device_meta["manufacturer"]

    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    client = ModbusTcpClient(ip, port=port)

    payload = {
        "ip": ip,
        "node_id": node_id,
        "device_type": device_type,
        "manufacturer": manufacturer,
        "timestamp": timestamp
    }

    if not client.connect():
        payload["status"] = "offline"
        publish_payload(mqtt_client, payload)
        return

    try:
        if device_type == "UPS":
            raw_registers = read_ups_registers(client, node_id)
            report = build_ups_report(raw_registers)

            payload["status"] = "online"
            payload["ups_report"] = report

        elif device_type == "Energy Meter":
            raw_registers = read_energy_meter_registers(client, node_id)
            report = build_energy_meter_report(raw_registers)

            payload["status"] = "online"
            payload["energy_report"] = report

        else:
            payload["status"] = "online"

        publish_payload(mqtt_client, payload)

    except Exception:
        payload["status"] = "offline"
        publish_payload(mqtt_client, payload)

    finally:
        client.close()


def publish_payload(mqtt_client, payload):
    try:
        mqtt_client.publish(MQTT_TOPIC, json.dumps(payload))
        print(f"Published: {payload['ip']} node {payload['node_id']} -> {payload.get('status')}")
    except Exception as e:
        print(f"MQTT publish failed for {payload['ip']} node {payload['node_id']}: {e}")


def build_mqtt_client():
    client = mqtt.Client(client_id=MQTT_CLIENT_ID)
    client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, keepalive=60)
    client.loop_start()
    return client


def continuous_monitor_loop(mqtt_client):
    """
    Repeats forever:
    - Load device list from node_discovery.json
    - Poll every device in order, publishing each result
    - Wait out the remainder of CYCLE_SECONDS before next cycle
    """
    with open(NODE_DISCOVERY_FILE) as f:
        discovery_data = json.load(f)

    device_list = flatten_device_list(discovery_data)
    print(f"Loaded {len(device_list)} devices for continuous monitoring.")

    while True:
        cycle_start = time.time()

        for device_meta in device_list:
            poll_single_device(mqtt_client, device_meta)

        elapsed = time.time() - cycle_start
        remaining = CYCLE_SECONDS - elapsed

        if remaining > 0:
            time.sleep(remaining)


def main():
    run_discovery_and_save()

    mqtt_client = build_mqtt_client()

    try:
        continuous_monitor_loop(mqtt_client)
    finally:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()


if __name__ == "__main__":
    main()
