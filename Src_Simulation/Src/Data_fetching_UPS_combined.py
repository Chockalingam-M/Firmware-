"""
Auto Modbus Discovery
- Detect local network
- Ping hosts in parallel
- Check TCP/502 in parallel
- Scan Modbus Unit IDs 1-247
- Save node_discovery.json
"""
import ipaddress,json,subprocess,socket
from concurrent.futures import ThreadPoolExecutor,as_completed
from datetime import datetime
import netifaces
from pymodbus.client import ModbusTcpClient

PING_TIMEOUT=1
SOCKET_TIMEOUT=1
MAX_THREADS=100
PORT=502
NODE_MIN=1
NODE_MAX=247

with open("register_requirements.json") as f:
    requirements = json.load(f)


def get_network_info():
    for iface in netifaces.interfaces():
        if iface=="lo": continue
        try:
            addrs=netifaces.ifaddresses(iface)
            if netifaces.AF_INET in addrs:
                info=addrs[netifaces.AF_INET][0]
                return info["addr"],info["netmask"]
        except Exception:
            pass
    return None,None

def ping_host(ip):
    try:
        r=subprocess.run(["ping","-c","1","-W",str(PING_TIMEOUT),str(ip)],
                         stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        return ip if r.returncode==0 else None
    except:
        return None

def discover_hosts(network):
    hosts=[str(h) for h in network.hosts()]
    active=[]
    with ThreadPoolExecutor(max_workers=MAX_THREADS) as ex:
        futs=[ex.submit(ping_host,h) for h in hosts]
        for f in as_completed(futs):
            r=f.result()
            if r: active.append(r)
    return sorted(active,key=lambda x:tuple(map(int,x.split("."))))

def check_port(ip):
    s=socket.socket()
    s.settimeout(SOCKET_TIMEOUT)
    try:
        if s.connect_ex((ip,PORT))==0:
            return ip
    finally:
        s.close()
    return None

def discover_modbus(active):
    out=[]
    with ThreadPoolExecutor(max_workers=MAX_THREADS) as ex:
        futs=[ex.submit(check_port,ip) for ip in active]
        for f in as_completed(futs):
            r=f.result()
            if r: out.append(r)
    return sorted(out,key=lambda x:tuple(map(int,x.split("."))))

def scan_nodes(ip):
    nodes = []

    sock = None

    try:
        # Create ONE connection only
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(SOCKET_TIMEOUT)
        sock.connect((ip, PORT))

        transaction_id = 1

        for unit in range(NODE_MIN, NODE_MAX + 1):

            try:
                # Build MBAP header
                packet = (
                    transaction_id.to_bytes(2, "big") +   # Transaction ID
                    b"\x00\x00" +                         # Protocol ID
                    b"\x00\x06" +                         # Length
                    bytes([unit]) +                       # Unit ID
                    b"\x03" +                             # Function Code
                    b"\x00\x00" +                         # Start Address
                    b"\x00\x01"                           # Quantity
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

# ==========================================
# ASCII Decoder
# ==========================================

def decode_ascii(registers):
    text = ""
    for reg in registers:
        text += chr((reg >> 8) & 0xFF)
        text += chr(reg & 0xFF)

    return text.replace("\x00", "").strip()


# ==========================================
# Generic register value decoder
# ==========================================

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


# ==========================================
# UPS Detection
# Function Code 03
# ==========================================

def detect_ups(client, node):

    try:

        result = client.read_holding_registers(
            address=1003,
            count=7,
            device_id=node
        )

        if result.isError():
            return False, None

        manufacturer = decode_ascii(result.registers)

        if manufacturer != "":
            return True, manufacturer

        return False, None

    except:
        return False, None


# ==========================================
# Energy Meter Detection
# Function Code 04
# ==========================================

def detect_energy_meter(client, node):

    try:

        result = client.read_input_registers(
            address=0,
            count=2,
            device_id=node
        )

        if result.isError():
            return False

        return True

    except:
        return False


# ==========================================
# Read full UPS register set from
# register_requirements.json
# ==========================================

def read_ups_registers(client, node):

    device_cfg = requirements["UPS"]

    data = {}

    for reg in device_cfg["registers"]:

        if device_cfg["function_code"] == 3:

            result = client.read_holding_registers(
                address=reg["address"],
                count=reg["count"],
                device_id=node
            )

        else:

            result = client.read_input_registers(
                address=reg["address"],
                count=reg["count"],
                device_id=node
            )

        if result.isError():
            data[reg["name"]] = None
            continue

        data[reg["name"]] = decode_value(reg["type"], result.registers)

    return data


# ==========================================
# Build UPS Report
# (uses only the names defined in
#  register_requirements.json -> UPS,
#  no addresses/counts hardcoded here)
# ==========================================

def build_ups_report(data):

    manufacturer = data.get("Manufacturer ID")
    if not manufacturer:
        manufacturer = "Unknown"

    # ---------- Input Phase ----------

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

    # ---------- Output Rated VA ----------

    output_rated_va = data.get("Output Rated VA")

    if output_rated_va is None:
        output_rated_va = 0

    report = {
        "manufacturer": manufacturer,
        "input_phase": input_phase,
        "phase_text": phase_text,
        "output_rated_va": output_rated_va
    }

    # ---------- UPS Working Status ----------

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

        # UPS Failed Bit (Bit 4)
        ups_failed = (ups_status >> 4) & 1

        report["line_voltage"] = line_voltage
        report["input_frequency"] = input_frequency
        report["output_voltage"] = output_voltage
        report["output_frequency"] = output_frequency
        report["output_current"] = output_current
        report["output_load"] = output_load
        report["battery_voltage"] = battery_voltage
        report["temperature"] = temperature
        report["ups_status"] = ups_status
        report["battery_runtime"] = battery_runtime
        report["ups_failed"] = bool(ups_failed)

    # ---------- UPS Mode ----------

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


# ==========================================
# Print UPS Report (optional helper)
# ==========================================

def print_ups_report(ip, node, report):

    print("\n==========================================")
    print(f"   UPS INFORMATION - {ip} (Node {node})")
    print("==========================================")

    print(f"Manufacturer ID      : {report['manufacturer']}")
    print(f"Input Phase          : {report['input_phase']} ({report['phase_text']})")
    print(f"Output Rated VA      : {report['output_rated_va']} VA")

    print("------------------------------------------")

    if report["status_available"]:

        print(f"Line Voltage         : {report['line_voltage']:.1f} V")
        print(f"Input Frequency      : {report['input_frequency']:.1f} Hz")

        print(f"Output Voltage       : {report['output_voltage']:.1f} V")
        print(f"Output Frequency     : {report['output_frequency']:.2f} Hz")

        print(f"Output Current       : {report['output_current']:.2f} A")
        print(f"Output Load          : {report['output_load']:.1f} %")

        print(f"Battery Voltage      : {report['battery_voltage']:.1f} V")
        print(f"Battery Runtime      : {report['battery_runtime']} Minutes")

        print(f"UPS Temperature      : {report['temperature']:.1f} \u00b0C")

        print(f"UPS Status Raw       : 0x{report['ups_status']:04X}")
        print(f"UPS Failed           : {'YES' if report['ups_failed'] else 'NO'}")

    else:

        print("Unable to read UPS status.")

    print(f"UPS Mode             : {report['ups_mode']}")


# ==========================================
# Identify all nodes inside one IP
# ==========================================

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

        # ---------- UPS ----------

        is_ups, manufacturer = detect_ups(client, node)

        if is_ups:
            raw_registers = read_ups_registers(client, node)

            info["device_type"] = "UPS"
            info["manufacturer"] = manufacturer
            info["registers"] = None
            info["ups_report"] = build_ups_report(raw_registers)

        # ---------- Energy Meter ----------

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


def main():

    ip, mask = get_network_info()

    if not ip:
        print("No network")
        return

    net = ipaddress.IPv4Network(f"{ip}/{mask}", strict=False)

    print("Scanning", net)

    # Step 1 - Find active IPs
    active = discover_hosts(net)
    print("Active IPs:", len(active))

    # Step 2 - Find Modbus devices
    modbus = discover_modbus(active)
    print("Modbus IPs:", len(modbus))

    # Step 3 - Scan node IDs
    raw_devices = []

    with ThreadPoolExecutor(
        max_workers=min(MAX_THREADS, len(modbus) or 1)
    ) as ex:

        futures = [ex.submit(scan_nodes, ip) for ip in modbus]

        for f in as_completed(futures):
            raw_devices.append(f.result())

    # Step 4 - Identify devices
    devices = []

    with ThreadPoolExecutor(
        max_workers=min(MAX_THREADS, len(raw_devices) or 1)
    ) as ex:

        futures = [ex.submit(identify_devices, d) for d in raw_devices]

        for f in as_completed(futures):
            devices.append(f.result())

    # Step 5 - Save JSON
    result = {
        "scan_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "network": str(net),
        "total_active_ips": len(active),
        "total_modbus_devices": len(modbus),
        "devices": devices
    }

    with open("node_discovery.json", "w") as fp:
        json.dump(result, fp, indent=4)

    print(json.dumps(result, indent=4))


if __name__ == "__main__":
    main()
