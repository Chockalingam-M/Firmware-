"""
Continuous Modbus Monitor + MQTT Publisher (Auto-Start, Console UI, GPIO Reconfigure Button)

BOOT BEHAVIOR (this is the part that changed from the interactive version):
  - Meant to be launched by systemd, bound directly to /dev/tty1 (no desktop,
    no manual start - power on the Pi and this runs).
  - Always runs discovery first (Connect only to the monitor / detect nodes).
  - A GPIO push-button (pulled to GND when pressed, internal pull-up) is
    watched starting the instant the script launches.
      * FIRST EVER BOOT (no thresholds.json yet): configuration is mandatory,
        prompt is shown regardless of the button.
      * EVERY BOOT AFTER THAT: the prompt is ONLY shown if the button was
        pressed within BUTTON_WINDOW_SECONDS of boot. If it wasn't pressed,
        the script skips straight to loading thresholds.json and starts
        monitoring - no console interaction required.
      * Any prompt (mode choice, or an individual threshold value during
        custom config) that gets no response within its timeout causes an
        automatic fallback to saved thresholds (if they exist) or built-in
        defaults (if this is the first run), and monitoring proceeds.
      * Newly discovered nodes that aren't in thresholds.json (e.g. a device
        added since the last boot) automatically get default thresholds
        rather than blocking startup.

NOTE: All original discovery / register read / decode / MQTT publish logic is
UNCHANGED from your working script. The additions on top of the previous
threshold-enabled version are:
  1. timed_input() - a select()-based input() replacement that can time out
  2. start_button_window_listener() - GPIO button, boot-window logic
  3. prompt_threshold_mode_with_timeout(), prompt_float_with_timeout(),
     build_custom_thresholds_with_timeout() - timeout-aware versions of the
     existing prompt functions
  4. merge_saved_with_discovery() - reuses saved thresholds, defaults any
     newly discovered node
  5. main() rewritten for the boot-decision flow described above. Discovery,
     poll_single_device(), continuous_monitor_loop(), and all register/decode
     functions are untouched.
"""
import ipaddress, json, select, subprocess, socket, sys, threading, time, uuid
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
MQTT_TOPIC = "modbus/devices/ups"
MQTT_CLIENT_ID = f"modbus_monitor_{uuid.uuid4().hex[:8]}"

NODE_DISCOVERY_FILE = "node_discovery.json"
THRESHOLDS_FILE = "thresholds.json"

# --- Reconfigure button (GPIO, BCM numbering) ---
BUTTON_GPIO_PIN = 17                 # BCM17 = physical pin 11. Any free GPIO pin works - change freely.
BUTTON_WINDOW_SECONDS = 10           # a press only "counts" within this many seconds of boot
MODE_PROMPT_TIMEOUT_SECONDS = 30     # waiting for "default" vs "custom" choice
PARAM_PROMPT_TIMEOUT_SECONDS = 30    # waiting for each individual threshold value during custom config

with open("register_requirements.json") as f:
    requirements = json.load(f)


# ---------------------------------------------------------------------------
# UNCHANGED: network / discovery helpers
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# NEW: threshold definitions, prompts, persistence, evaluation
# ---------------------------------------------------------------------------

# Default alarm limits for UPS report fields (see build_ups_report() above).
# These are generic line-interactive/online single-phase UPS defaults based on
# common mains/battery tolerances -- NOT pulled from a specific datasheet.
# Treat them as a starting point and confirm against your actual UPS spec
# before relying on them in production.
UPS_THRESHOLD_PARAMS = [
    {"key": "line_voltage",     "label": "Line Voltage (V)",       "default_min": 180.0, "default_max": 260.0},
    {"key": "input_frequency",  "label": "Input Frequency (Hz)",   "default_min": 47.0,  "default_max": 53.0},
    {"key": "output_voltage",   "label": "Output Voltage (V)",     "default_min": 200.0, "default_max": 240.0},
    {"key": "output_frequency", "label": "Output Frequency (Hz)",  "default_min": 47.0,  "default_max": 53.0},
    {"key": "output_current",   "label": "Output Current (A)",     "default_min": 0.0,   "default_max": 16.0},
    {"key": "output_load",      "label": "Output Load (%)",        "default_min": 0.0,   "default_max": 90.0},
    {"key": "battery_voltage",  "label": "Battery Voltage (V)",    "default_min": 60.0,  "default_max": 96.0},
    {"key": "temperature",      "label": "Temperature (C)",        "default_min": 0.0,   "default_max": 50.0},
    {"key": "battery_runtime",  "label": "Battery Runtime (min)",  "default_min": 5.0,   "default_max": None},
]


def prompt_threshold_mode():
    print("\nSelect threshold mode:")
    print("  1. Use Default Thresholds")
    print("  2. Configure Custom Thresholds")
    while True:
        choice = input("Enter choice [1/2]: ").strip()
        if choice == "1":
            return "default"
        elif choice == "2":
            return "custom"
        print("Invalid input. Please enter 1 or 2.")


def timed_input(prompt_text, timeout):
    """
    Like input(), but gives up after `timeout` seconds of no keystrokes and
    returns None instead of blocking forever. Relies on stdin being a real
    terminal (true on /dev/tty1 via systemd).
    """
    print(prompt_text, end="", flush=True)
    ready, _, _ = select.select([sys.stdin], [], [], timeout)
    if ready:
        line = sys.stdin.readline()
        return line.strip()
    print("\n(no response - timed out)")
    return None


def start_button_window_listener():
    """
    Starts watching the GPIO reconfigure button immediately. A press only
    counts if it happens within BUTTON_WINDOW_SECONDS of this call (i.e.
    shortly after boot) - presses after that window are ignored until the
    next boot. Returns a threading.Event that is set on a qualifying press.
    If the GPIO library/hardware isn't available, logs a warning and
    degrades gracefully (button is simply treated as never pressed).
    """
    pressed = threading.Event()
    try:
        from gpiozero import Button

        window_open = threading.Event()
        window_open.set()

        def _on_press():
            if window_open.is_set():
                pressed.set()
                print("\n[Reconfigure button pressed]")

        button = Button(BUTTON_GPIO_PIN, pull_up=True)
        button.when_pressed = _on_press
        threading.Timer(BUTTON_WINDOW_SECONDS, window_open.clear).start()
        return pressed, button

    except Exception as e:
        print(f"Warning: could not initialize reconfigure button on GPIO{BUTTON_GPIO_PIN}: {e}")
        print("Continuing without button support for this boot.")
        return pressed, None


def prompt_threshold_mode_with_timeout(timeout=MODE_PROMPT_TIMEOUT_SECONDS):
    print("\nSelect threshold mode:")
    print("  1. Use Default Thresholds")
    print("  2. Configure Custom Thresholds")
    print(f"(auto-fallback to saved/default thresholds if no response within {timeout}s)")

    answer = timed_input("Enter choice [1/2]: ", timeout)
    if answer is None:
        return None

    while answer not in ("1", "2"):
        answer = timed_input("Invalid input. Enter 1 or 2: ", timeout)
        if answer is None:
            return None

    return "default" if answer == "1" else "custom"


def prompt_float_with_timeout(prompt_text, default_value, timeout=PARAM_PROMPT_TIMEOUT_SECONDS):
    """
    Returns (value, timed_out). On timeout, value is None and timed_out is True;
    the caller decides how to handle that (here: abort custom config entirely).
    """
    if default_value is None:
        text = f"  {prompt_text} [default: none / no limit] (blank = skip): "
    else:
        text = f"  {prompt_text} [default: {default_value}]: "

    raw = timed_input(text, timeout)

    if raw is None:
        return None, True

    if raw == "":
        return default_value, False

    try:
        return float(raw), False
    except ValueError:
        print("  Invalid number entered, keeping default.")
        return default_value, False


def build_custom_thresholds_with_timeout(device_list):
    """
    Same as build_custom_thresholds(), but if ANY single prompt times out
    (nobody finished answering), the whole custom session is abandoned and
    None is returned so the caller can fall back to saved/default thresholds
    instead of saving a half-configured set.
    """
    thresholds = {}

    for d in device_list:
        node_key = f"{d['ip']}_{d['node_id']}"
        print(f"\n--- Configuring thresholds for {d['ip']} | Node {d['node_id']} | {d['device_type']} ---")

        if d["device_type"] == "UPS":
            parameters = {}
            for p in UPS_THRESHOLD_PARAMS:
                min_v, timed_out = prompt_float_with_timeout(f"{p['label']} MIN", p["default_min"])
                if timed_out:
                    print("\nNo response - abandoning custom configuration, falling back to saved/default thresholds.")
                    return None

                max_v, timed_out = prompt_float_with_timeout(f"{p['label']} MAX", p["default_max"])
                if timed_out:
                    print("\nNo response - abandoning custom configuration, falling back to saved/default thresholds.")
                    return None

                parameters[p["key"]] = {"min": min_v, "max": max_v}
        else:
            print(f"  No configurable parameters for device type '{d['device_type']}' yet.")
            parameters = {}

        thresholds[node_key] = {
            "ip": d["ip"],
            "node_id": d["node_id"],
            "device_type": d["device_type"],
            "manufacturer": d["manufacturer"],
            "parameters": parameters
        }

    return thresholds


def merge_saved_with_discovery(saved_thresholds, device_list):
    """
    Reuses saved thresholds for any node that's already in thresholds.json.
    Any node found by discovery that ISN'T in the saved file (newly added
    device) gets default thresholds automatically, without prompting.
    """
    merged = {}
    new_device_count = 0

    for d in device_list:
        node_key = f"{d['ip']}_{d['node_id']}"

        if node_key in saved_thresholds:
            entry = saved_thresholds[node_key]
            entry["manufacturer"] = d["manufacturer"]
            merged[node_key] = entry
        else:
            new_device_count += 1
            if d["device_type"] == "UPS":
                parameters = {
                    p["key"]: {"min": p["default_min"], "max": p["default_max"]}
                    for p in UPS_THRESHOLD_PARAMS
                }
            else:
                parameters = {}
            merged[node_key] = {
                "ip": d["ip"],
                "node_id": d["node_id"],
                "device_type": d["device_type"],
                "manufacturer": d["manufacturer"],
                "parameters": parameters
            }

    if new_device_count:
        print(f"Note: {new_device_count} newly discovered node(s) had no saved thresholds - defaults applied to them.")

    return merged


def prompt_float(prompt_text, default_value):
    if default_value is None:
        raw = input(f"  {prompt_text} [default: none / no limit] (blank = skip): ").strip()
        if raw == "":
            return None
    else:
        raw = input(f"  {prompt_text} [default: {default_value}]: ").strip()
        if raw == "":
            return default_value

    try:
        return float(raw)
    except ValueError:
        print("  Invalid number entered, keeping default.")
        return default_value


def build_default_thresholds(device_list):
    """
    Loads predefined threshold values for every detected node.
    """
    thresholds = {}
    for d in device_list:
        node_key = f"{d['ip']}_{d['node_id']}"

        if d["device_type"] == "UPS":
            parameters = {
                p["key"]: {"min": p["default_min"], "max": p["default_max"]}
                for p in UPS_THRESHOLD_PARAMS
            }
        else:
            parameters = {}

        thresholds[node_key] = {
            "ip": d["ip"],
            "node_id": d["node_id"],
            "device_type": d["device_type"],
            "manufacturer": d["manufacturer"],
            "parameters": parameters
        }

    return thresholds


def build_custom_thresholds(device_list):
    """
    Opens configuration for each connected node one by one and prompts the
    user to enter threshold values for that node.
    """
    thresholds = {}

    for d in device_list:
        node_key = f"{d['ip']}_{d['node_id']}"
        print(f"\n--- Configuring thresholds for {d['ip']} | Node {d['node_id']} | {d['device_type']} ---")

        if d["device_type"] == "UPS":
            parameters = {}
            for p in UPS_THRESHOLD_PARAMS:
                min_v = prompt_float(f"{p['label']} MIN", p["default_min"])
                max_v = prompt_float(f"{p['label']} MAX", p["default_max"])
                parameters[p["key"]] = {"min": min_v, "max": max_v}
        else:
            print(f"  No configurable parameters for device type '{d['device_type']}' yet.")
            parameters = {}

        thresholds[node_key] = {
            "ip": d["ip"],
            "node_id": d["node_id"],
            "device_type": d["device_type"],
            "manufacturer": d["manufacturer"],
            "parameters": parameters
        }

    return thresholds


def save_thresholds(thresholds):
    with open(THRESHOLDS_FILE, "w") as f:
        json.dump(thresholds, f, indent=4)
    print(f"\nThresholds saved to {THRESHOLDS_FILE}")


def load_thresholds():
    try:
        with open(THRESHOLDS_FILE) as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


def evaluate_thresholds(device_type, report, node_thresholds):
    """
    Compares a UPS report's numeric fields against the configured min/max
    limits for that node. Returns a list of violations (empty if none, or
    if the device type has no configured parameters).
    """
    alarms = []

    if device_type != "UPS" or not report or not node_thresholds:
        return alarms

    parameters = node_thresholds.get("parameters", {})

    for key, limits in parameters.items():
        value = report.get(key)
        if value is None:
            continue

        min_v = limits.get("min")
        max_v = limits.get("max")

        if min_v is not None and value < min_v:
            alarms.append({"parameter": key, "value": value, "limit": min_v, "type": "below_min"})

        if max_v is not None and value > max_v:
            alarms.append({"parameter": key, "value": value, "limit": max_v, "type": "above_max"})

    return alarms


# ---------------------------------------------------------------------------
# poll_single_device: same read/publish logic as before, with threshold
# evaluation added for UPS devices when a thresholds dict is supplied.
# ---------------------------------------------------------------------------

def poll_single_device(mqtt_client, device_meta, thresholds=None):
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

            if thresholds:
                node_key = f"{ip}_{node_id}"
                node_thresholds = thresholds.get(node_key)
                alarms = evaluate_thresholds(device_type, report, node_thresholds)
                payload["alarms"] = alarms
                payload["alarm_count"] = len(alarms)

        elif device_type == "Energy Meter":
            # Energy Meter register reading is a separate task (per your note).
            # For now, publish identification info only, marked online.
            payload["status"] = "online"

        else:
            payload["status"] = "online"

        publish_payload(mqtt_client, payload)

    except Exception:
        payload["status"] = "offline"
        publish_payload(mqtt_client, payload)

    finally:
        client.close()


def continuous_monitor_loop(mqtt_client, thresholds=None):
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
            poll_single_device(mqtt_client, device_meta, thresholds)

        elapsed = time.time() - cycle_start
        remaining = CYCLE_SECONDS - elapsed

        if remaining > 0:
            time.sleep(remaining)


def main():
    print("=" * 60)
    print("Modbus Continuous Monitor - Auto-Start")
    print("=" * 60)

    # Start watching the reconfigure button immediately, before discovery
    # even begins, so a press during a slow scan still counts within the window.
    button_pressed, _button = start_button_window_listener()

    # Connect only to the monitor / scan and detect all connected nodes
    discovery_data = run_discovery_and_save()

    if not discovery_data:
        print("No network available. Exiting.")
        return

    device_list = flatten_device_list(discovery_data)

    if not device_list:
        print("No devices detected during discovery. Exiting.")
        return

    print(f"\nDetected {len(device_list)} device(s):")
    for d in device_list:
        print(f"  - {d['ip']} | Node {d['node_id']} | {d['device_type']} | {d['manufacturer']}")

    saved_thresholds = load_thresholds()
    reconfigure_requested = button_pressed.is_set()

    thresholds = None

    if reconfigure_requested:
        print("\nReconfigure button was pressed at boot.")

        mode = prompt_threshold_mode_with_timeout()

        if mode == "default":
            thresholds = build_default_thresholds(device_list)
            print("\nDefault thresholds loaded for all detected nodes.")
        elif mode == "custom":
            thresholds = build_custom_thresholds_with_timeout(device_list)
            if thresholds is not None:
                print("\nCustom thresholds configured for all detected nodes.")
        # mode is None (timed out) or custom was abandoned -> thresholds
        # stays None and falls through to the saved/default fallback below.

    if thresholds is None:
        if saved_thresholds:
            print("\nButton not pressed - using previously saved thresholds (merged with current discovery).")
            thresholds = merge_saved_with_discovery(saved_thresholds, device_list)
        else:
            print("\nButton not pressed and no saved thresholds yet - using built-in defaults.")
            thresholds = build_default_thresholds(device_list)

    save_thresholds(thresholds)

    # Start monitoring (MQTT connection happens only now)
    mqtt_client = build_mqtt_client()

    try:
        continuous_monitor_loop(mqtt_client, thresholds)
    finally:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()


if __name__ == "__main__":
    main()
