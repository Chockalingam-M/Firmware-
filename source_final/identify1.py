# =============================================================================
# Continuous Modbus Monitor + MQTT Publisher
# =============================================================================
# Behaviour summary:
#   STARTUP (every boot / power cycle):
#     1. Run full network discovery unconditionally.
#     2. Merge result with existing node_discovery.json:
#          - New devices/nodes   → added                  this is new
#          - Offline devices     → kept (not removed)     this is new
#          - Previously known    → updated with fresh data
#     3. Write merged result back to node_discovery.json.
#     4. Publish updated device registry to MQTT (retained).
#     5. Start parallel Modbus polling loop (one thread per gateway IP).
#     6. Start PI health publisher thread (every 2 s, independent).
#
#   RUNTIME:
#     - Modbus polling: all devices polled in parallel by IP gateway.
#     - PI health: CPU %, RAM, disk, CPU temp → "modbus/pi/health" every 2 s.
#     - No periodic re-discovery while running; only on next reboot.
#
#   Supported device types:
#     - Energy Meter (Masibus EM2140)
#     - Energy Meter - Multispan (MPD-194-M1)
#     - UPS
# =============================================================================

import ipaddress
import json
import math
import socket
import struct
import subprocess
import time
import uuid
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

import netifaces
import psutil
from pymodbus.client import ModbusTcpClient
import paho.mqtt.client as mqtt

# =============================================================================
# Global constants
# =============================================================================

PING_TIMEOUT        = 1
SOCKET_TIMEOUT      = 1
MAX_THREADS         = 100
PORT                = 502
NODE_MIN            = 1
NODE_MAX            = 247

CYCLE_SECONDS       = 12          # target duration for one full Modbus poll cycle
MAX_IP_THREADS      = 24          # max concurrent gateway-IP threads during polling
IP_GROUP_TARGET_SECONDS = 6       # hard per-IP deadline within a cycle

MQTT_BROKER_HOST    = "localhost"
MQTT_BROKER_PORT    = 1883
MQTT_TOPIC          = "modbus/devices"
MQTT_REGISTRY_TOPIC = "modbus/devices/registry"
MQTT_PI_HEALTH_TOPIC = "modbus/pi/health"
MQTT_CLIENT_ID      = f"modbus_monitor_{uuid.uuid4().hex[:8]}"

PI_HEALTH_INTERVAL  = 2          # seconds between PI health publishes

NODE_DISCOVERY_FILE = "node_discovery.json"

# Load register definitions at startup
with open("register_requirements.json") as _f:
    requirements = json.load(_f)

# =============================================================================
# Multispan MPD-194-M1 identification constants
# =============================================================================
# No dedicated model/ID register. Identified by its documented config block:
#   reg 150 = Address  (float32, swapped word order, value == own slave address)
#   reg 152 = Baudrate (float32, swapped word order, enum 0-3)
#   reg 154 = Parity   (float32, swapped word order, enum 0-2)
MULTISPAN_CONFIG_BLOCK_ADDRESS  = 150
MULTISPAN_CONFIG_BLOCK_COUNT    = 6
MULTISPAN_ADDRESS_MIN           = 1
MULTISPAN_ADDRESS_MAX           = 125
MULTISPAN_VALID_BAUDRATE_CODES  = (0, 1, 2, 3)
MULTISPAN_VALID_PARITY_CODES    = (0, 1, 2)
MULTISPAN_FLOAT_TOLERANCE       = 0.01

# =============================================================================
# Masibus EM2140 identification constants
# =============================================================================
# No datasheet-confirmed ID register. Identified by plausible Frequency +
# Voltage values read from input registers. Lower-confidence fallback.
MASIBUS_FREQ_MIN    = 45.0
MASIBUS_FREQ_MAX    = 65.0
MASIBUS_VOLTAGE_MIN = 50.0
MASIBUS_VOLTAGE_MAX = 500.0


# =============================================================================
# Network helpers
# =============================================================================

def get_network_info():
    """Return (ip, netmask) of the first non-loopback IPv4 interface."""
    for iface in netifaces.interfaces():
        if iface == "lo":
            continue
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
        r = subprocess.run(
            ["ping", "-c", "1", "-W", str(PING_TIMEOUT), str(ip)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        return ip if r.returncode == 0 else None
    except Exception:
        return None


def discover_hosts(network):
    """Ping-sweep the network and return list of responding IPs."""
    hosts = [str(h) for h in network.hosts()]
    active = []
    with ThreadPoolExecutor(max_workers=MAX_THREADS) as ex:
        for r in as_completed([ex.submit(ping_host, h) for h in hosts]):
            if r.result():
                active.append(r.result())
    return sorted(active, key=lambda x: tuple(map(int, x.split("."))))


def check_port(ip):
    """Return ip if Modbus port 502 is open, else None."""
    s = socket.socket()
    s.settimeout(SOCKET_TIMEOUT)
    try:
        return ip if s.connect_ex((ip, PORT)) == 0 else None
    finally:
        s.close()


def discover_modbus(active):
    """Filter active IPs to those with port 502 open."""
    out = []
    with ThreadPoolExecutor(max_workers=MAX_THREADS) as ex:
        for r in as_completed([ex.submit(check_port, ip) for ip in active]):
            if r.result():
                out.append(r.result())
    return sorted(out, key=lambda x: tuple(map(int, x.split("."))))


def scan_nodes(ip):
    """
    Probe all Modbus node IDs (1-247) on a gateway IP over a single
    persistent TCP socket and return those that respond.
    """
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
                    b"\x00\x00\x00\x06" +
                    bytes([unit]) +
                    b"\x03\x00\x00\x00\x01"
                )
                sock.sendall(packet)
                response = sock.recv(1024)
                if len(response) >= 7 and response[6] == unit:
                    print(f"  {ip} -> Node {unit} found")
                    nodes.append(unit)
                transaction_id += 1
            except (socket.timeout, Exception):
                continue
    except Exception:
        pass
    finally:
        if sock:
            sock.close()

    return {"ip": ip, "port": PORT, "active_nodes": nodes}


# =============================================================================
# Register decode helpers
# =============================================================================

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
        return (registers[0] >> 8) & 0xFF
    return registers


def decode_float(registers, index):
    """
    Decode a big-endian float32 from two consecutive 16-bit registers
    (high word first). Used for Masibus / UPS devices.
    """
    return struct.unpack(">f", struct.pack(">HH", registers[index], registers[index + 1]))[0]


def decode_float_multispan(registers, index):
    """
    Decode a float32 the way the Multispan MPD-194-M1 encodes it:
    low word first, high word second (confirmed against a real unit).
    """
    return struct.unpack(">f", struct.pack(">HH", registers[index + 1], registers[index]))[0]


def _is_close_to_one_of(value, valid_ints, tol=MULTISPAN_FLOAT_TOLERANCE):
    if not math.isfinite(value):
        return False
    return any(abs(value - v) <= tol for v in valid_ints)


def _is_close_to_int_in_range(value, low, high, tol=MULTISPAN_FLOAT_TOLERANCE):
    if not math.isfinite(value):
        return False
    rounded = round(value)
    return abs(value - rounded) <= tol and low <= rounded <= high


# =============================================================================
# Device detection
# =============================================================================

def detect_ups(client, node):
    """
    Identify a UPS by reading a printable ASCII manufacturer string
    from holding register 1003. Garbage bytes from an energy meter
    won't pass the printable + ASCII + length checks.
    """
    try:
        result = client.read_holding_registers(address=1003, count=7, device_id=node)
        if result.isError():
            return False, None
        manufacturer = decode_ascii(result.registers)
        if len(manufacturer) >= 3 and manufacturer.isprintable() and all(ord(c) < 128 for c in manufacturer):
            return True, manufacturer
        return False, None
    except Exception:
        return False, None


def detect_multispan(client, node):
    """
    Identify a Multispan MPD-194-M1 via its documented config registers
    (Address / Baudrate / Parity at holding regs 150-155). All three
    values must decode to their documented enum ranges AND the Address
    must equal the queried node ID.
    """
    try:
        result = client.read_holding_registers(
            address=MULTISPAN_CONFIG_BLOCK_ADDRESS,
            count=MULTISPAN_CONFIG_BLOCK_COUNT,
            device_id=node
        )
        if result.isError():
            return False

        regs = result.registers
        address_val  = decode_float_multispan(regs, 0)
        baudrate_val = decode_float_multispan(regs, 2)
        parity_val   = decode_float_multispan(regs, 4)

        return (
            _is_close_to_int_in_range(address_val, MULTISPAN_ADDRESS_MIN, MULTISPAN_ADDRESS_MAX)
            and _is_close_to_int_in_range(address_val, node, node)
            and _is_close_to_one_of(baudrate_val, MULTISPAN_VALID_BAUDRATE_CODES)
            and _is_close_to_one_of(parity_val, MULTISPAN_VALID_PARITY_CODES)
        )
    except Exception:
        return False


def can_read_multispan_block(client, node):
    """
    Last-resort fallback: if the node responds cleanly to the Multispan
    main measurement block read (FC03, address 0, count 100), treat it
    as Multispan rather than leaving it UNKNOWN with no data.
    """
    try:
        result = client.read_holding_registers(address=0, count=100, device_id=node)
        return not result.isError()
    except Exception:
        return False


def detect_masibus(client, node):
    """
    Identify a Masibus EM2140 by checking that decoded Frequency and
    Voltage are finite, non-zero, and physically plausible.
    Lower-confidence fallback — replace with a real signature if a
    register map becomes available.
    """
    try:
        result = client.read_input_registers(address=0, count=88, device_id=node)
        if not result.isError():
            regs = result.registers
            frequency = decode_float(regs, 0)
            voltage   = decode_float(regs, 10)
            if (math.isfinite(frequency) and MASIBUS_FREQ_MIN <= frequency <= MASIBUS_FREQ_MAX
                    and math.isfinite(voltage) and MASIBUS_VOLTAGE_MIN <= voltage <= MASIBUS_VOLTAGE_MAX):
                return True, "Masibus"
    except Exception:
        pass
    return False, None


# =============================================================================
# Register readers
# =============================================================================

def read_ups_registers(client, node):
    device_cfg = requirements["UPS"]
    data = {}
    for reg in device_cfg["registers"]:
        fn = (client.read_holding_registers if device_cfg["function_code"] == 3
              else client.read_input_registers)
        result = fn(address=reg["address"], count=reg["count"], device_id=node)
        data[reg["name"]] = None if result.isError() else decode_value(reg["type"], result.registers)
    return data


def read_energy_meter_registers(client, node):
    """
    Masibus EM2140: two-block read (measurements at 0, runtime at 300).
    """
    device_cfg = requirements["Energy Meter"]
    block_data = {}
    for block in device_cfg["blocks"]:
        result = client.read_input_registers(
            address=block["address"], count=block["count"], device_id=node
        )
        block_data[block["block_name"]] = None if result.isError() else result.registers

    data = {}
    for field in device_cfg["fields"]:
        registers = block_data.get(field["block"])
        if registers is None:
            data[field["name"]] = None
        elif field["type"] == "float32":
            data[field["name"]] = round(decode_float(registers, field["index"]), 4)
        else:
            data[field["name"]] = registers[field["index"]]
    return data


def read_multispan_meter_registers(client, node):
    """
    Multispan MPD-194-M1: single contiguous block (FC03, address 0,
    count 100), decoded with swapped-word float32.
    """
    device_cfg = requirements["Energy Meter - Multispan"]
    block_data = {}
    for block in device_cfg["blocks"]:
        result = client.read_holding_registers(
            address=block["address"], count=block["count"], device_id=node
        )
        block_data[block["block_name"]] = None if result.isError() else result.registers

    data = {}
    for field in device_cfg["fields"]:
        registers = block_data.get(field["block"])
        if registers is None:
            data[field["name"]] = None
        elif field["type"] == "float32":
            data[field["name"]] = round(decode_float_multispan(registers, field["index"]), 4)
        else:
            data[field["name"]] = registers[field["index"]]
    return data


# =============================================================================
# Report builders
# =============================================================================

def build_ups_report(data):
    manufacturer = data.get("Manufacturer ID") or "Unknown"

    input_phase = data.get("Input Phase")
    phase_text = {1: "Single Phase", 2: "Two Phase", 3: "Three Phase"}.get(
        input_phase, "Unknown"
    )

    report = {
        "manufacturer":    manufacturer,
        "input_phase":     input_phase if input_phase is not None else -1,
        "phase_text":      phase_text,
        "output_rated_va": data.get("Output Rated VA") or 0,
    }

    r = data.get("UPS Working Status")
    if r is None:
        report["status_available"] = False
    else:
        report["status_available"]  = True
        report["line_voltage"]      = f"{r[0] / 10.0} V"
        report["input_frequency"]   = f"{r[1] / 10.0} Hz"
        report["output_voltage"]    = f"{r[2] / 10.0} V"
        report["output_frequency"]  = f"{r[3] / 100.0} Hz"
        report["output_current"]    = f"{r[4] / 100.0} A"
        report["output_load"]       = f"{r[5] / 10.0} %"
        report["battery_voltage"]   = f"{r[8] / 10.0} V"
        report["temperature"]       = f"{r[10] / 10.0} °C"
        report["ups_status"]        = r[11]
        report["battery_runtime"]   = f"{r[22]} min"
        report["ups_failed"]        = bool((r[11] >> 4) & 1)

    mode_lookup = {
        0x42: "Battery Mode",   0x43: "Converter Mode",  0x44: "Shutdown Mode",
        0x45: "ECO Mode",       0x46: "Fault Mode",       0x4C: "Line Mode",
        0x50: "Power On Mode",  0x53: "Standby Mode",     0x54: "Battery Test Mode",
        0x59: "Bypass Mode",
    }
    mode_code = data.get("UPS Mode")
    report["ups_mode"] = (mode_lookup.get(mode_code, f"Unknown (0x{mode_code:02X})")
                          if mode_code is not None else "Unknown")
    return report


def build_energy_meter_report(data):
    source = data.get("Power Source")
    power_source = ("Unknown" if source is None
                    else "EB Running" if source == 0
                    else "DG Running" if source == 1
                    else f"Unknown ({source})")
    return {
        "frequency":        f"{data.get('Frequency')} Hz",
        "power_factor":     data.get("Power Factor"),
        "voltage_l1":       f"{data.get('Voltage L1')} V",
        "current_l1":       f"{data.get('Current L1')} A",
        "active_power":     f"{data.get('Active Power')} W",
        "eb_energy":        f"{data.get('EB Energy')} kWh",
        "dg_energy":        f"{data.get('DG Energy')} kWh",
        "power_source":     power_source,
        "power_interrupts": data.get("Power Interrupts"),
    }


def build_multispan_report(data):
    return {
        "total_kwh":    f"{data.get('Total kWh')} kWh",
        "total_kvah":   f"{data.get('Total kVAh')} kVAh",
        "voltage_l1n":  f"{data.get('Voltage L1-N')} V",
        "current_l1":   f"{data.get('Current L1')} A",
        "active_power": f"{data.get('Total Active Power')} kW",
        "power_factor": data.get("Power Factor"),
        "frequency":    f"{data.get('Frequency')} Hz",
    }


# =============================================================================
# Device identification (run once during discovery)
# =============================================================================

def identify_devices(device):
    """
    Connect to one gateway IP, identify every node's device type, and
    return a structured dict ready for node_discovery.json.

    Detection order:
      1. UPS         — printable ASCII manufacturer string at HR 1003
      2. Multispan   — config-register signature (Address/Baudrate/Parity)
      3. Masibus     — Frequency + Voltage plausibility check (input regs)
      4. Multispan (fallback) — responds to the main measurement block read
    """
    ip   = device["ip"]
    port = device["port"]

    client = ModbusTcpClient(ip, port=port)
    if not client.connect():
        return device

    identified_nodes = []
    for node in device["active_nodes"]:
        info = {
            "node_id":     node,
            "device_type": "UNKNOWN",
            "manufacturer": None,
        }

        is_ups, manufacturer = detect_ups(client, node)
        if is_ups:
            info["device_type"]  = "UPS"
            info["manufacturer"] = manufacturer

        elif detect_multispan(client, node):
            info["device_type"]  = "Energy Meter - Multispan"
            info["manufacturer"] = "Multispan"

        else:
            is_masibus, masibus_mfr = detect_masibus(client, node)
            if is_masibus:
                info["device_type"]  = "Energy Meter"
                info["manufacturer"] = masibus_mfr

            elif can_read_multispan_block(client, node):
                info["device_type"]  = "Energy Meter - Multispan"
                info["manufacturer"] = "Multispan"

        identified_nodes.append(info)

    client.close()
    return {"ip": ip, "port": port, "devices": identified_nodes}


# =============================================================================
# Discovery pipeline
# =============================================================================

def run_full_discovery():
    """
    Full network discovery: ping sweep → port check → node scan →
    device identification. Returns a discovery dict or None on failure.
    """
    ip, mask = get_network_info()
    if not ip:
        print("[discovery] No network interface found.")
        return None

    net = ipaddress.IPv4Network(f"{ip}/{mask}", strict=False)
    print(f"[discovery] Scanning network {net} ...")

    active = discover_hosts(net)
    print(f"[discovery] Active IPs: {len(active)}")

    modbus_ips = discover_modbus(active)
    print(f"[discovery] Modbus IPs: {len(modbus_ips)}")

    if not modbus_ips:
        print("[discovery] No Modbus devices found on network.")
        return None

    raw_devices = []
    with ThreadPoolExecutor(max_workers=min(MAX_THREADS, len(modbus_ips))) as ex:
        for f in as_completed([ex.submit(scan_nodes, ip) for ip in modbus_ips]):
            raw_devices.append(f.result())

    devices = []
    with ThreadPoolExecutor(max_workers=min(MAX_THREADS, len(raw_devices) or 1)) as ex:
        for f in as_completed([ex.submit(identify_devices, d) for d in raw_devices]):
            devices.append(f.result())

    return {
        "scan_time":            datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "network":              str(net),
        "total_active_ips":     len(active),
        "total_modbus_devices": len(modbus_ips),
        "devices":              devices,
    }


def merge_discovery_data(old_data, new_data):
    """
    Additive merge: new scan results take priority for devices that
    responded. Devices/nodes that were in old_data but did NOT respond
    in the new scan are kept as-is (offline devices are never removed).
    New devices/nodes found in new_data are added.
    """
    if not old_data or "devices" not in old_data:
        return new_data

    old_by_ip = {d["ip"]: d for d in old_data.get("devices", [])}
    new_by_ip = {d["ip"]: d for d in new_data.get("devices", [])}

    merged_devices = []
    seen_ips = set()

    # Process every IP found in the new scan
    for ip, new_entry in new_by_ip.items():
        seen_ips.add(ip)
        old_entry = old_by_ip.get(ip)

        if old_entry is None:
            # Brand new gateway IP — take it wholesale
            merged_devices.append(new_entry)
            continue

        old_nodes = {n["node_id"]: n for n in old_entry.get("devices", [])}
        new_nodes = {n["node_id"]: n for n in new_entry.get("devices", [])}

        # Start with all freshly discovered nodes
        merged_nodes = list(new_nodes.values())

        # Keep any previously known node not seen in this scan (offline)
        for node_id, old_node in old_nodes.items():
            if node_id not in new_nodes:
                print(f"[merge] {ip} node {node_id} not found in new scan — kept from previous discovery.")
                merged_nodes.append(old_node)

        # Log genuinely new nodes
        for node_id in new_nodes:
            if node_id not in old_nodes:
                print(f"[merge] {ip} node {node_id} is NEW — added to node_discovery.")

        merged_devices.append({
            "ip":      ip,
            "port":    new_entry.get("port", old_entry.get("port")),
            "devices": merged_nodes,
        })

    # Keep every IP from old_data that the new scan didn't see at all
    for ip, old_entry in old_by_ip.items():
        if ip not in seen_ips:
            print(f"[merge] {ip} not found in new scan — kept from previous discovery.")
            merged_devices.append(old_entry)

    merged = dict(new_data)
    merged["devices"] = merged_devices
    return merged


def run_discovery_and_save():
    """
    Run full discovery unconditionally, merge with existing
    node_discovery.json (if any), write the merged result back, and
    return it. Returns None if the network scan itself failed.
    """
    # Read current file before scanning (for merge)
    old_data = None
    try:
        with open(NODE_DISCOVERY_FILE) as fp:
            old_data = json.load(fp)
        print(f"[discovery] Loaded existing {NODE_DISCOVERY_FILE} for merge.")
    except Exception:
        print(f"[discovery] No existing {NODE_DISCOVERY_FILE} — will create fresh.")

    new_data = run_full_discovery()
    if new_data is None:
        return None

    merged = merge_discovery_data(old_data, new_data)

    with open(NODE_DISCOVERY_FILE, "w") as fp:
        json.dump(merged, fp, indent=4)

    total_nodes = sum(
        len(entry.get("devices", [])) for entry in merged.get("devices", [])
    )
    print(f"[discovery] Saved {NODE_DISCOVERY_FILE}: "
          f"{len(merged.get('devices', []))} gateway(s), {total_nodes} node(s).")
    return merged


def ensure_discovery_on_startup(max_delay=30):
    """
    Called ONCE at startup (before the polling loop begins).
    Runs discovery unconditionally — file existing is irrelevant.
    Retries with backoff if the network isn't ready yet (boot-time race).
    Returns the merged discovery dict once successful.
    """
    print("[startup] Starting mandatory discovery scan ...")
    delay = 1
    while True:
        result = safe_call("startup_discovery", run_discovery_and_save)
        if result is not None:
            total_nodes = sum(
                len(e.get("devices", [])) for e in result.get("devices", [])
            )
            print(f"[startup] Discovery complete — "
                  f"{len(result.get('devices', []))} gateway(s), "
                  f"{total_nodes} node(s) ready for polling.")
            return result

        print(f"[startup] Discovery failed (network not ready?), "
              f"retrying in {delay}s ...")
        time.sleep(delay)
        delay = min(delay * 2, max_delay)


# =============================================================================
# Safety wrapper
# =============================================================================

def safe_call(label, fn, *args, **kwargs):
    """
    Run fn(*args, **kwargs), swallow any exception, log it, return None
    on failure. Ensures no single failure can crash a thread or the process.
    """
    try:
        return fn(*args, **kwargs)
    except Exception as e:
        print(f"[safety] {label} failed but was contained: {e}")
        return None


# =============================================================================
# MQTT helpers
# =============================================================================

def build_mqtt_client_safe(max_delay=30):
    """Connect to MQTT broker with backoff retry."""
    delay = 1
    while True:
        try:
            client = mqtt.Client(client_id=MQTT_CLIENT_ID)
            client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, keepalive=60)
            client.loop_start()
            print("[mqtt] Connected to broker.")
            return client
        except Exception as e:
            print(f"[mqtt] Broker unavailable ({e}), retrying in {delay}s ...")
            time.sleep(delay)
            delay = min(delay * 2, max_delay)


def publish_payload(mqtt_client, payload):
    try:
        mqtt_client.publish(MQTT_TOPIC, json.dumps(payload))
        print(f"[poll] Published {payload['ip']} node {payload['node_id']} "
              f"-> {payload.get('status')}")
    except Exception as e:
        print(f"[mqtt] Publish failed for {payload['ip']} "
              f"node {payload['node_id']}: {e}")


def publish_device_registry(mqtt_client, discovery_data):
    """
    Publish the complete device registry (static identity of every
    known device) to MQTT_REGISTRY_TOPIC with retain=True so downstream
    subscribers always see the current list, even if they connect after
    startup. Called at startup and again whenever discovery updates the list.
    """
    registry = []
    for entry in discovery_data.get("devices", []):
        for dev in entry.get("devices", []):
            registry.append({
                "ip":           entry.get("ip"),
                "port":         entry.get("port"),
                "node_id":      dev.get("node_id"),
                "device_type":  dev.get("device_type", "UNKNOWN"),
                "manufacturer": dev.get("manufacturer"),
                "registered_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })

    payload = {"total_devices": len(registry), "devices": registry}
    try:
        mqtt_client.publish(MQTT_REGISTRY_TOPIC, json.dumps(payload), retain=True)
        print(f"[mqtt] Registry published: {len(registry)} device(s) "
              f"-> {MQTT_REGISTRY_TOPIC}")
    except Exception as e:
        print(f"[mqtt] Registry publish failed: {e}")


# =============================================================================
# Parallel Modbus polling
# =============================================================================

def flatten_device_list(discovery_data):
    """Build a flat list of device dicts from discovery_data."""
    flat = []
    for entry in discovery_data.get("devices", []):
        for dev in entry.get("devices", []):
            flat.append({
                "ip":           entry["ip"],
                "port":         entry["port"],
                "node_id":      dev["node_id"],
                "device_type":  dev.get("device_type", "UNKNOWN"),
                "manufacturer": dev.get("manufacturer"),
            })
    return flat


def group_devices_by_ip(device_list):
    """Group flat device list by (ip, port) preserving node order."""
    groups = {}
    for dev in device_list:
        key = (dev["ip"], dev["port"])
        groups.setdefault(key, []).append(dev)
    return groups


def _publish_offline(mqtt_client, ip, device_meta, status="offline"):
    payload = {
        "ip":           ip,
        "node_id":      device_meta["node_id"],
        "device_type":  device_meta["device_type"],
        "manufacturer": device_meta["manufacturer"],
        "timestamp":    datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "status":       status,
    }
    publish_payload(mqtt_client, payload)


def poll_ip_group(mqtt_client, ip, port, devices_for_ip):
    """
    Open ONE TCP connection to this gateway IP and poll every node on it
    sequentially. Nodes within one IP are always polled sequentially to
    respect RS485 bus constraints. Concurrent calls to this function
    from the thread pool provide parallelism across different gateway IPs.

    Safety guarantees:
      - Hard per-IP deadline (IP_GROUP_TARGET_SECONDS): remaining nodes
        are marked "skipped_deadline" rather than blocking the cycle.
      - Top-level try/except: no exception escapes this thread.
    """
    start = time.time()
    try:
        client = ModbusTcpClient(ip, port=port, timeout=SOCKET_TIMEOUT)
        try:
            connected = client.connect()
        except Exception:
            connected = False

        if not connected:
            for dev in devices_for_ip:
                safe_call("publish_offline", _publish_offline, mqtt_client, ip, dev, "offline")
            return

        for i, device_meta in enumerate(devices_for_ip):
            if time.time() - start >= IP_GROUP_TARGET_SECONDS:
                for remaining in devices_for_ip[i:]:
                    safe_call("publish_skipped", _publish_offline,
                              mqtt_client, ip, remaining, "skipped_deadline")
                break

            node_id     = device_meta["node_id"]
            device_type = device_meta["device_type"]
            timestamp   = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            payload = {
                "ip":           ip,
                "node_id":      node_id,
                "device_type":  device_type,
                "manufacturer": device_meta["manufacturer"],
                "timestamp":    timestamp,
            }

            try:
                if device_type == "UPS":
                    raw = read_ups_registers(client, node_id)
                    payload["status"]     = "online"
                    payload["ups_report"] = build_ups_report(raw)

                elif device_type == "Energy Meter":
                    raw = read_energy_meter_registers(client, node_id)
                    payload["status"]        = "online"
                    payload["energy_report"] = build_energy_meter_report(raw)

                elif device_type == "Energy Meter - Multispan":
                    raw = read_multispan_meter_registers(client, node_id)
                    payload["status"]       = "online"
                    payload["meter_report"] = build_multispan_report(raw)

                else:
                    payload["status"] = "online"

                safe_call("publish_online", publish_payload, mqtt_client, payload)

            except Exception:
                payload["status"] = "offline"
                safe_call("publish_after_read_fail", publish_payload, mqtt_client, payload)

        safe_call("client_close", client.close)

        elapsed = time.time() - start
        if elapsed > IP_GROUP_TARGET_SECONDS:
            print(f"[timing] {ip}: {len(devices_for_ip)} node(s) took "
                  f"{elapsed:.2f}s (target {IP_GROUP_TARGET_SECONDS}s)")

    except Exception as e:
        print(f"[safety] poll_ip_group crashed for {ip} but was contained: {e}")


def continuous_monitor_loop_parallel(mqtt_client, discovery_data):
    """
    Main polling loop. Loads the device list from discovery_data (already
    in memory — no file re-read, no re-discovery). Each cycle runs all
    gateway IPs in parallel via a thread pool. Loops forever.
    """
    device_list = flatten_device_list(discovery_data)
    ip_groups   = group_devices_by_ip(device_list)
    worker_count = min(MAX_IP_THREADS, len(ip_groups) or 1)

    print(f"[poll] Starting parallel polling: {len(device_list)} node(s) "
          f"across {len(ip_groups)} gateway(s).")

    while True:
        try:
            cycle_start = time.time()

            with ThreadPoolExecutor(max_workers=worker_count) as ex:
                futures = [
                    ex.submit(poll_ip_group, mqtt_client, ip, port, devs)
                    for (ip, port), devs in ip_groups.items()
                ]
                for f in as_completed(futures):
                    safe_call("ip_group_result", f.result)

            elapsed = time.time() - cycle_start
            print(f"[poll] Cycle done in {elapsed:.2f}s across {len(ip_groups)} gateway(s).")

            remaining = CYCLE_SECONDS - elapsed
            if remaining > 0:
                time.sleep(remaining)

        except Exception as e:
            print(f"[safety] Polling cycle failed but was contained: {e}")
            time.sleep(2)


# =============================================================================
# PI health publisher (background thread, every 2 seconds)
# =============================================================================

def get_cpu_temperature():
    """
    Read the Raspberry Pi CPU temperature from the thermal zone sysfs
    file. Returns temperature in °C as a float, or None if unavailable.
    """
    try:
        with open("/sys/class/thermal/thermal_zone0/temp") as f:
            return round(int(f.read().strip()) / 1000.0, 1)
    except Exception:
        return None


def collect_pi_health():
    """
    Collect Raspberry Pi system health metrics and return as a dict
    with units included in the values for easy Grafana / dashboard use.
    """
    cpu_percent  = psutil.cpu_percent(interval=None)
    cpu_freq     = psutil.cpu_freq()
    ram          = psutil.virtual_memory()
    disk         = psutil.disk_usage("/")
    cpu_temp     = get_cpu_temperature()

    return {
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),

        # CPU
        "cpu_usage_percent":     f"{cpu_percent} %",
        "cpu_frequency_mhz":     f"{round(cpu_freq.current, 1)} MHz" if cpu_freq else "N/A",
        "cpu_frequency_min_mhz": f"{round(cpu_freq.min, 1)} MHz"     if cpu_freq else "N/A",
        "cpu_frequency_max_mhz": f"{round(cpu_freq.max, 1)} MHz"     if cpu_freq else "N/A",
        "cpu_temperature_c":     f"{cpu_temp} °C"                    if cpu_temp is not None else "N/A",

        # RAM
        "ram_total_mb":     f"{round(ram.total     / 1024**2, 1)} MB",
        "ram_used_mb":      f"{round(ram.used      / 1024**2, 1)} MB",
        "ram_available_mb": f"{round(ram.available / 1024**2, 1)} MB",
        "ram_free_mb":      f"{round(ram.free      / 1024**2, 1)} MB",
        "ram_usage_percent": f"{ram.percent} %",

        # Disk
        "disk_total_gb":    f"{round(disk.total / 1024**3, 2)} GB",
        "disk_used_gb":     f"{round(disk.used  / 1024**3, 2)} GB",
        "disk_free_gb":     f"{round(disk.free  / 1024**3, 2)} GB",
        "disk_usage_percent": f"{disk.percent} %",
    }


def pi_health_publisher(mqtt_client, stop_event):
    """
    Background thread: collect PI health metrics and publish to
    MQTT_PI_HEALTH_TOPIC every PI_HEALTH_INTERVAL seconds.
    Stops cleanly when stop_event is set (e.g. on KeyboardInterrupt).
    """
    print(f"[pi-health] Publisher started — interval {PI_HEALTH_INTERVAL}s "
          f"-> {MQTT_PI_HEALTH_TOPIC}")
    while not stop_event.is_set():
        try:
            health = collect_pi_health()
            mqtt_client.publish(MQTT_PI_HEALTH_TOPIC, json.dumps(health))
            print(f"[pi-health] CPU {health['cpu_usage_percent']}  "
                  f"RAM {health['ram_usage_percent']}  "
                  f"Temp {health['cpu_temperature_c']}")
        except Exception as e:
            print(f"[pi-health] Publish failed: {e}")

        stop_event.wait(PI_HEALTH_INTERVAL)

    print("[pi-health] Publisher stopped.")


# =============================================================================
# Entry point
# =============================================================================

def main():
    # ------------------------------------------------------------------
    # Step 1: Unconditional discovery at every startup.
    #         Retries with backoff if the network isn't ready yet.
    #         Merges with existing node_discovery.json (adds new nodes,
    #         keeps offline nodes, updates known nodes).
    # ------------------------------------------------------------------
    discovery_data = ensure_discovery_on_startup()

    # ------------------------------------------------------------------
    # Step 2: Connect to MQTT broker (with backoff retry).
    # ------------------------------------------------------------------
    mqtt_client = build_mqtt_client_safe()

    # ------------------------------------------------------------------
    # Step 3: Publish the (now up-to-date) device registry so Grafana
    #         and other subscribers immediately see the current device list.
    # ------------------------------------------------------------------
    safe_call("publish_registry", publish_device_registry, mqtt_client, discovery_data)

    # ------------------------------------------------------------------
    # Step 4: Start the PI health publisher as a background daemon thread.
    #         Completely independent of the Modbus polling cycle.
    # ------------------------------------------------------------------
    stop_event = threading.Event()
    health_thread = threading.Thread(
        target=pi_health_publisher,
        args=(mqtt_client, stop_event),
        daemon=True,
        name="pi-health-publisher",
    )
    health_thread.start()

    # ------------------------------------------------------------------
    # Step 5: Run the parallel Modbus polling loop.
    #         Outer loop auto-restarts if it ever exits unexpectedly.
    # ------------------------------------------------------------------
    try:
        while True:
            safe_call(
                "continuous_monitor_loop_parallel",
                continuous_monitor_loop_parallel,
                mqtt_client,
                discovery_data,
            )
            print("[safety] Polling loop exited unexpectedly — restarting in 5s ...")
            time.sleep(5)

    except KeyboardInterrupt:
        print("\n[shutdown] KeyboardInterrupt received — shutting down cleanly ...")

    finally:
        stop_event.set()
        health_thread.join(timeout=5)
        safe_call("mqtt_loop_stop",  mqtt_client.loop_stop)
        safe_call("mqtt_disconnect", mqtt_client.disconnect)
        print("[shutdown] Done.")


if __name__ == "__main__":
    main()
