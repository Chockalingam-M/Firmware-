# Data fetching from different manufacture of energy meter and UPS
# Where in this include the manufacture of multispan energy meter, which does not have particular register for ID,
# So used the diffrenece between manufacture to identify and fetch the data..

# manufacture from 3 different company for energy meter and 1 manufacture for UPS

"""
Continuous Modbus Monitor + MQTT Publisher
- Run full discovery once at startup -> save node_discovery.json
- Loop forever: read device list from node_discovery.json
- Poll each device in order, publish JSON to MQTT topic "modbus/devices"
- All 72 devices polled within a 2-minute cycle
- Offline devices publish an offline status payload instead
"""
import ipaddress, json, subprocess, socket, time, uuid, struct, math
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

CYCLE_SECONDS = 12          # total time budget for one full round of all devices
MQTT_BROKER_HOST = "localhost"
MQTT_BROKER_PORT = 1883
MQTT_TOPIC = "modbus/devices"
MQTT_REGISTRY_TOPIC = "modbus/devices/registry"
MQTT_CLIENT_ID = f"modbus_monitor_{uuid.uuid4().hex[:8]}"

NODE_DISCOVERY_FILE = "node_discovery.json"

with open("register_requirements.json") as f:
    requirements = json.load(f)

# --- Multispan MPD-194-M1 identification constants ---
# The MPD-194-M1 has no dedicated model/serial/device-ID register, and its
# datasheet only lists FC 0x03/0x04 for reads (no FC 0x2B Read Device
# Identification support). What it DOES document, and what no other device
# on this network is expected to share, is this exact combination:
#   - register 150 = Address   (R/W) - the meter's own configured slave
#     address, echoed back as a float32 value
#   - register 152 = Baudrate  (R/W) - float32-encoded enum: 0=4800,
#     1=9600, 2=19200, 3=38400
#   - register 154 = Parity    (R/W) - float32-encoded enum: 0=None,
#     1=Even, 2=Odd
#
# NOTE: this meter's confirmed-working register block (verified against a
# real unit) reads via FC 0x03 (Holding Registers) and decodes float32
# values with the two 16-bit words SWAPPED (low word first). Both facts
# were previously wrong in this file (FC 0x04 + normal word order), which
# is why Multispan meters were never being detected/read correctly. The
# config-block addresses below (150/152/154) were never confirmed against
# a real unit the way the measurement block was -- if detection still
# misses a real meter, re-verify this specific address range.
MULTISPAN_CONFIG_BLOCK_ADDRESS = 150   # first register of Address/Baudrate/Parity block
MULTISPAN_CONFIG_BLOCK_COUNT = 6       # 3 float32 values x 2 registers each
MULTISPAN_ADDRESS_MIN = 1              # per datasheet: "Slave Address : 1 to 125"
MULTISPAN_ADDRESS_MAX = 125
MULTISPAN_VALID_BAUDRATE_CODES = (0, 1, 2, 3)
MULTISPAN_VALID_PARITY_CODES = (0, 1, 2)
MULTISPAN_FLOAT_TOLERANCE = 0.01       # how close a float must be to a whole number

# --- Masibus EM2140 identification constants ---
# No datasheet-confirmed ID register is available for this device either,
# so its detection still falls back to a Frequency/Voltage plausibility
# check. This is a known lower-confidence path - if you get a Masibus
# register map later, it should be replaced the same way Multispan's was.
MASIBUS_FREQ_MIN = 45.0
MASIBUS_FREQ_MAX = 65.0
MASIBUS_VOLTAGE_MIN = 50.0
MASIBUS_VOLTAGE_MAX = 500.0

# --- Elmeasure energy meter identification constants ---
# ============================================================
# ADDITIVE ONLY - new manufacturer, nothing above this block touched
# ============================================================
# No datasheet-confirmed ID register exists for Elmeasure either (same
# situation as Masibus). Detection uses a plausibility check on THREE
# decoded fields (Frequency, PF Average, VLN Average) read via FC 0x03
# starting at protocol address 100 (Modicon 40101) - confirmed working
# against a real unit at 192.168.5.254 node 5.
#
# Word order: Elmeasure uses the SAME swapped-word float32 encoding
# already confirmed for Multispan (low word first, high word second).
# This is NOT a coincidence to rely on long-term - it's simply what was
# verified against the real Elmeasure unit's working script - but it
# does mean the existing decode_float_multispan() logic can be reused
# via a thin wrapper (decode_float_elmeasure) instead of duplicating it.
#
# Detection order: checked BEFORE detect_masibus() because:
#   1. It's stricter (3 simultaneous fields vs Masibus's 2).
#   2. It shares FC03 with the Multispan weak fallback
#      (can_read_multispan_block) and must claim the node before that
#      permissive fallback silently mislabels it as Multispan - which is
#      exactly what was happening before this fix (Elmeasure nodes were
#      going "online" but reporting garbage as Multispan).
ELMEASURE_BLOCK_ADDRESS = 100
# NOTE: count is 70, matching the CONFIRMED-WORKING standalone script
# (REGISTER_COUNT = 70), NOT the 82 originally supplied in the spec
# message. Reading past register 100+70 (Modicon 40171+) on this
# converter produces no response at all rather than a clean Modbus
# exception, which silently made every detect_elmeasure() call fail
# and burned 3 retries per attempt. 70 is large enough for every field
# in use here (max index is "Wh Delivered" at 66, needing registers
# 66-67, well under 70).
ELMEASURE_BLOCK_COUNT = 70
ELMEASURE_FREQ_MIN = 45.0
ELMEASURE_FREQ_MAX = 65.0
ELMEASURE_PF_MIN = -1.05
ELMEASURE_PF_MAX = 1.05
ELMEASURE_VLN_MIN = 50.0
ELMEASURE_VLN_MAX = 500.0


def get_network_info():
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
    hosts = [str(h) for h in network.hosts()]
    active = []
    with ThreadPoolExecutor(max_workers=MAX_THREADS) as ex:
        futs = [ex.submit(ping_host, h) for h in hosts]
        for f in as_completed(futs):
            r = f.result()
            if r:
                active.append(r)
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
            if r:
                out.append(r)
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
    Normal word order (high word first). Used for Masibus / UPS style
    devices - NOT for Multispan or Elmeasure, which need the swapped-word
    decoders below.
    """
    return struct.unpack(
        ">f",
        struct.pack(
            ">HH",
            registers[index],
            registers[index + 1]
        )
    )[0]


def decode_float_multispan(registers, index):
    """
    Decodes a 32-bit float the way the MPD-194-M1 actually encodes it -
    confirmed against a real unit: the two 16-bit words are SWAPPED
    relative to plain big-endian float32 (low word first, high word
    second). Using decode_float() (normal order) on this meter produces
    wrong/garbage values without raising an error, which is why Multispan
    readings were silently broken.
    """
    return struct.unpack(
        ">f",
        struct.pack(
            ">HH",
            registers[index + 1],   # low word first
            registers[index]        # high word second
        )
    )[0]


# ============================================================
# ADDITIVE ONLY - Elmeasure decode wrapper
# ============================================================
def decode_float_elmeasure(registers, index):
    """
    Elmeasure meters use the SAME swapped 16-bit word order already
    confirmed for Multispan (low word first, high word second) -
    confirmed against a real Elmeasure unit via FC 0x03, Modicon 40101
    (protocol address 100). Implemented as a thin wrapper around
    decode_float_multispan() so the swap logic lives in exactly one
    place and decode_float_multispan() itself stays untouched.
    """
    return decode_float_multispan(registers, index)


def _is_close_to_one_of(value, valid_ints, tol=MULTISPAN_FLOAT_TOLERANCE):
    """True if `value` is within `tol` of one of the given integers."""
    if not math.isfinite(value):
        return False
    return any(abs(value - v) <= tol for v in valid_ints)


def _is_close_to_int_in_range(value, low, high, tol=MULTISPAN_FLOAT_TOLERANCE):
    """True if `value` is within `tol` of a whole number inside [low, high]."""
    if not math.isfinite(value):
        return False
    rounded = round(value)
    return abs(value - rounded) <= tol and low <= rounded <= high


def detect_ups(client, node):
    try:
        result = client.read_holding_registers(address=1003, count=7, device_id=node)
        if result.isError():
            return False, None
        manufacturer = decode_ascii(result.registers)
        # Guard: a real manufacturer ID is non-empty, printable ASCII only,
        # and at least 3 characters long. Garbage bytes decoded from unrelated
        # register space (e.g. on an energy meter) can produce a non-empty
        # string but will contain non-printable or high-byte characters that
        # a legitimate manufacturer string never would.
        if (
            len(manufacturer) >= 3
            and manufacturer.isprintable()
            and all(ord(c) < 128 for c in manufacturer)
        ):
            return True, manufacturer
        return False, None
    except Exception:
        return False, None


def detect_multispan(client, node):
    """
    Identifies a Multispan MPD-194-M1 by reading its documented
    configuration registers (Address, Baudrate, Parity) and checking that
    they decode to the exact, small, enumerated values the datasheet
    defines - rather than checking whether an unrelated measurement
    "looks physically plausible".

    Per the MPD-194-M1 Modbus map:
      - register 150 = Address, float32, must be a whole number between
        1 and 125 (the meter's documented valid slave-address range) AND
        must equal the unit/node id we are querying it as (the meter
        should echo back its own configured address).
      - register 152 = Baudrate, float32, must be a whole number in
        {0, 1, 2, 3}.
      - register 154 = Parity, float32, must be a whole number in
        {0, 1, 2}.
    All three checks passing is a strong, datasheet-grounded signature:
    it relies on documented enum ranges rather than assumptions about
    what a "normal" voltage or frequency looks like.

    Reads via FC 0x03 (Holding Registers) and decodes with the swapped
    word order confirmed against a real MPD-194-M1 unit - both of which
    were previously wrong (FC 0x04 + normal word order) and caused this
    check to fail even on a real Multispan meter.

    Returns: True if this node matches the Multispan signature, else False.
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

        address_val = decode_float_multispan(regs, 0)    # registers 150-151
        baudrate_val = decode_float_multispan(regs, 2)    # registers 152-153
        parity_val = decode_float_multispan(regs, 4)      # registers 154-155

        address_in_range = _is_close_to_int_in_range(
            address_val, MULTISPAN_ADDRESS_MIN, MULTISPAN_ADDRESS_MAX
        )
        address_matches_node = _is_close_to_int_in_range(address_val, node, node)
        baudrate_ok = _is_close_to_one_of(baudrate_val, MULTISPAN_VALID_BAUDRATE_CODES)
        parity_ok = _is_close_to_one_of(parity_val, MULTISPAN_VALID_PARITY_CODES)

        return address_in_range and address_matches_node and baudrate_ok and parity_ok
    except Exception:
        return False


def can_read_multispan_block(client, node):
    """
    Last-resort fallback used only when a node matches neither UPS,
    the strict Multispan config-register signature, Elmeasure, nor the
    Masibus plausibility check.

    Attempts a plain read of the Multispan main measurement block
    (address 0, count 100, FC03 - Holding Registers, matching the
    confirmed-working register map for this meter). If the read
    completes without a Modbus error, we treat that as enough reason to
    report the node as Multispan and pull its data, rather than leaving
    it as UNKNOWN with nothing published.

    This is weaker evidence than detect_multispan() - it only proves
    the device accepts that address/count request, not that the
    decoded values are actually meaningful. Use it as a stopgap, and
    keep checking real units with the register scan script so
    detect_multispan() can be tightened or corrected instead of relying
    on this fallback long-term.

    NOTE: detect_elmeasure() is checked BEFORE this fallback is ever
    reached, specifically because this fallback used to silently
    swallow Elmeasure nodes (same FC03, overlapping-looking address
    space) and mislabel them as Multispan with garbage decoded values.
    """
    try:
        result = client.read_holding_registers(address=0, count=100, device_id=node)
        return not result.isError()
    except Exception:
        return False


def detect_masibus(client, node):
    """
    Tries to identify a Masibus EM2140 by checking whether the decoded
    Frequency and Voltage are finite, non-zero, and physically plausible.

    NOTE: this is a lower-confidence fallback kept only because no
    datasheet-confirmed ID/config register is currently available for
    this device (unlike Multispan, see detect_multispan()). If a Masibus
    register map becomes available, this should be replaced with a real
    signature the same way Multispan's was.

    Returns: (detected: bool, manufacturer: str or None)
    """
    try:
        result = client.read_input_registers(address=0, count=88, device_id=node)
        if not result.isError():
            regs = result.registers
            frequency = decode_float(regs, 0)     # register index 0
            voltage = decode_float(regs, 10)      # register index 10

            freq_sane = math.isfinite(frequency) and (MASIBUS_FREQ_MIN <= frequency <= MASIBUS_FREQ_MAX)
            volt_sane = math.isfinite(voltage) and (MASIBUS_VOLTAGE_MIN <= voltage <= MASIBUS_VOLTAGE_MAX)

            if freq_sane and volt_sane:
                return True, "Masibus"
    except Exception:
        pass

    return False, None


# ============================================================
# ADDITIVE ONLY - Elmeasure detection
# ============================================================
def detect_elmeasure(client, node):
    """
    Identifies an Elmeasure meter via its measurement block (FC 0x03,
    protocol address 100 / Modicon 40101), checking that Frequency,
    PF Average, and VLN Average are ALL simultaneously plausible.

    Confirmed-working reference: 192.168.5.254, node 5 - read via
    read_holding_registers(address=100, count=82), swapped-word float32
    decode (same as Multispan).

    Three simultaneous checks make this stricter than the 2-field
    Masibus check - deliberately so, since both devices lack a
    dedicated ID register and this check must win the node away from
    Masibus/the weak Multispan fallback rather than lose to them.

    Returns: True if this node matches the Elmeasure signature, else False.
    """
    try:
        result = client.read_holding_registers(
            address=ELMEASURE_BLOCK_ADDRESS,
            count=ELMEASURE_BLOCK_COUNT,
            device_id=node
        )
        if result.isError():
            return False

        regs = result.registers

        frequency = decode_float_elmeasure(regs, 56)
        pf_average = decode_float_elmeasure(regs, 16)
        vln_average = decode_float_elmeasure(regs, 40)

        freq_sane = math.isfinite(frequency) and (ELMEASURE_FREQ_MIN <= frequency <= ELMEASURE_FREQ_MAX)
        pf_sane = math.isfinite(pf_average) and (ELMEASURE_PF_MIN <= pf_average <= ELMEASURE_PF_MAX)
        vln_sane = math.isfinite(vln_average) and (ELMEASURE_VLN_MIN <= vln_average <= ELMEASURE_VLN_MAX)

        return freq_sane and pf_sane and vln_sane
    except Exception:
        return False


def read_multispan_meter_registers(client, node):
    """
    Reads the Multispan MPD-194-M1 using its single contiguous block
    (address 0, count 100, FC03 - Holding Registers, matching the
    confirmed-working register map for this meter), then decodes each
    named field from that block using its index and the swapped-word
    float decode, as defined in register_requirements.json under
    "Energy Meter - Multispan".
    """
    device_cfg = requirements["Energy Meter - Multispan"]
    blocks_cfg = device_cfg["blocks"]
    fields_cfg = device_cfg["fields"]

    block_data = {}

    for block in blocks_cfg:
        result = client.read_holding_registers(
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
            data[field["name"]] = round(decode_float_multispan(registers, field["index"]), 4)
        else:
            data[field["name"]] = registers[field["index"]]

    return data


# ============================================================
# ADDITIVE ONLY - Elmeasure read + report
# ============================================================
def read_elmeasure_meter_registers(client, node):
    """
    Reads the Elmeasure meter using its single measurement block
    (address 100, count 82, FC03 - Holding Registers), then decodes each
    named field from that block using its index and the swapped-word
    float decode, as defined in register_requirements.json under
    "Energy Meter - Elmeasure". Mirrors read_multispan_meter_registers()
    in structure exactly.
    """
    device_cfg = requirements["Energy Meter - Elmeasure"]
    blocks_cfg = device_cfg["blocks"]
    fields_cfg = device_cfg["fields"]

    block_data = {}

    for block in blocks_cfg:
        result = client.read_holding_registers(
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
            data[field["name"]] = round(decode_float_elmeasure(registers, field["index"]), 4)
        else:
            data[field["name"]] = registers[field["index"]]

    return data


def build_elmeasure_report(data):
    """
    Mirrors build_multispan_report()/build_energy_meter_report() in
    structure: takes the decoded data dict from
    read_elmeasure_meter_registers() and produces a flat report dict
    for the MQTT payload.
    """
    watts_total = data.get("Watts Total")
    pf_average = data.get("PF Average")
    vln_average = data.get("VLN Average")
    v_r_phase = data.get("V R Phase")
    current_total = data.get("Current Total")
    frequency = data.get("Frequency")
    wh_delivered = data.get("Wh Delivered")

    report = {
        "watts_total": f"{watts_total} W",
        "pf_average": pf_average,
        "vln_average": f"{vln_average} V",
        "v_r_phase": f"{v_r_phase} V",
        "current_total": f"{current_total} A",
        "frequency": f"{frequency} Hz",
        "wh_delivered": f"{wh_delivered} Wh"
    }

    return report


def build_multispan_report(data):
    """
    Mirrors build_energy_meter_report()/build_ups_report() in structure:
    takes the decoded data dict from read_multispan_meter_registers() and
    produces a flat report dict for the MQTT payload.
    """
    total_kwh = data.get("Total kWh")
    total_kvah = data.get("Total kVAh")
    voltage_l1n = data.get("Voltage L1-N")
    current_l1 = data.get("Current L1")
    active_power = data.get("Total Active Power")
    power_factor = data.get("Power Factor")
    frequency = data.get("Frequency")

    report = {
        "total_kwh": f"{total_kwh} kWh",
        "total_kvah": f"{total_kvah} kVAh",
        "voltage_l1n": f"{voltage_l1n} V",
        "current_l1": f"{current_l1} A",
        "active_power": f"{active_power} kW",
        "power_factor": power_factor,
        "frequency": f"{frequency} Hz"
    }

    return report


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
        report["output_voltage"] = f"{output_voltage} V"
        report["output_frequency"] = f"{output_frequency}Hz"
        report["output_current"] = f"{output_current}A"
        report["output_load"] = f"{output_load}%"
        report["battery_voltage"] = f"{battery_voltage}V"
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

        # Detection order:
        # 1. UPS       - identified by a valid printable ASCII manufacturer
        #                string at holding register 1003.
        # 2. Multispan - identified by its documented Address/Baudrate/Parity
        #                config registers decoding to exact values within
        #                their known enum ranges (see detect_multispan()).
        # 3. Elmeasure - identified by 3 simultaneously-plausible decoded
        #                fields (Frequency/PF Average/VLN Average) at FC03
        #                address 100 (see detect_elmeasure()). Checked
        #                BEFORE Masibus and the weak Multispan fallback so
        #                neither of those mislabels an Elmeasure node.
        # 4. Masibus   - lower-confidence Frequency/Voltage plausibility
        #                fallback, kept only until a real register map is
        #                available for this device too.
        # 5. Multispan (fallback) - if nothing above matched, but the node
        #                still responds cleanly to the Multispan register
        #                block, report it as Multispan rather than leaving
        #                it UNKNOWN with no data (see can_read_multispan_block()).

        is_ups, manufacturer = detect_ups(client, node)

        if is_ups:
            raw_registers = read_ups_registers(client, node)

            info["device_type"] = "UPS"
            info["manufacturer"] = manufacturer
            info["registers"] = None
            info["ups_report"] = build_ups_report(raw_registers)

        elif detect_multispan(client, node):
            raw_registers = read_multispan_meter_registers(client, node)

            info["device_type"] = "Energy Meter - Multispan"
            info["manufacturer"] = "Multispan"
            info["registers"] = None
            info["meter_report"] = build_multispan_report(raw_registers)

        elif detect_elmeasure(client, node):
            raw_registers = read_elmeasure_meter_registers(client, node)

            info["device_type"] = "Energy Meter - Elmeasure"
            info["manufacturer"] = "Elmeasure"
            info["registers"] = None
            info["meter_report"] = build_elmeasure_report(raw_registers)

        else:
            is_masibus, masibus_manufacturer = detect_masibus(client, node)

            if is_masibus:
                info["device_type"] = "Energy Meter"
                info["manufacturer"] = masibus_manufacturer

            elif can_read_multispan_block(client, node):
                raw_registers = read_multispan_meter_registers(client, node)

                info["device_type"] = "Energy Meter - Multispan"
                info["manufacturer"] = "Multispan"
                info["registers"] = None
                info["meter_report"] = build_multispan_report(raw_registers)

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

        elif device_type == "Energy Meter - Multispan":
            raw_registers = read_multispan_meter_registers(client, node_id)
            report = build_multispan_report(raw_registers)

            payload["status"] = "online"
            payload["meter_report"] = report

        elif device_type == "Energy Meter - Elmeasure":
            raw_registers = read_elmeasure_meter_registers(client, node_id)
            report = build_elmeasure_report(raw_registers)

            payload["status"] = "online"
            payload["meter_report"] = report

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


def publish_device_registry(mqtt_client, discovery_data):
    """
    Publishes a single one-time message to MQTT_REGISTRY_TOPIC at startup,
    containing the static identity of every discovered device (ip, port,
    node_id, device_type, manufacturer). Downstream subscribers (e.g. Grafana)
    use this to know what devices exist without waiting for a telemetry cycle.
    Covers UPS, Energy Meter (Masibus), Energy Meter - Multispan, and
    Energy Meter - Elmeasure devices.
    """
    registry = []

    for entry in discovery_data.get("devices", []):
        ip = entry.get("ip")
        port = entry.get("port")
        for dev in entry.get("devices", []):
            device_type = dev.get("device_type", "UNKNOWN")
            manufacturer = dev.get("manufacturer")
            node_id = dev.get("node_id")

            record = {
                "ip": ip,
                "port": port,
                "node_id": node_id,
                "device_type": device_type,
                "manufacturer": manufacturer,
                "registered_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }

            registry.append(record)

    payload = {
        "total_devices": len(registry),
        "devices": registry
    }

    try:
        mqtt_client.publish(MQTT_REGISTRY_TOPIC, json.dumps(payload), retain=True)
        print(f"Registry published: {len(registry)} devices -> {MQTT_REGISTRY_TOPIC}")
    except Exception as e:
        print(f"Registry publish failed: {e}")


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

    NOTE: kept fully intact and unused by main() below. This is the
    original sequential (one device at a time, ~120s/cycle) path. You
    can switch back to it any time by changing the one line inside
    main() that currently calls continuous_monitor_loop_parallel().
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


# ============================================================
# ADDITIVE ONLY - Crash-safety helper
# ============================================================
# Used everywhere below to guarantee that a single failure (a bad read,
# a dropped connection, a corrupt file, an MQTT hiccup) is logged and
# contained instead of ever propagating up and killing a thread, a
# cycle, or the whole process.

def safe_call(label, fn, *args, **kwargs):
    """
    Runs fn(*args, **kwargs) and swallows ANY exception, logging it
    instead of letting it propagate. Returns fn's return value on
    success, None on failure.
    """
    try:
        return fn(*args, **kwargs)
    except Exception as e:
        print(f"[safety] {label} failed but was contained: {e}")
        return None


# ============================================================
# ADDITIVE ONLY - Parallel-by-IP polling (one thread per gateway IP)
# ============================================================
# Design rationale (matches the RS485 constraint already established in
# this project): converters only tolerate 1-4 concurrent TCP sessions,
# so concurrency is applied ACROSS gateway IPs, never WITHIN one IP.
# Nodes sharing a converter are still polled strictly sequentially over
# a single shared TCP connection - identical bus behavior to the existing
# poll_single_device() path above, just batched per IP instead of per node.
#
# All existing functions are reused as-is and untouched:
#   read_ups_registers, read_energy_meter_registers,
#   read_multispan_meter_registers, read_elmeasure_meter_registers,
#   build_ups_report, build_energy_meter_report, build_multispan_report,
#   build_elmeasure_report, publish_payload, flatten_device_list.
#
# NOTE on timeouts: SOCKET_TIMEOUT (1s, unchanged) is now passed explicitly
# into the polling ModbusTcpClient below, instead of relying on pymodbus's
# own default. It is kept at 1s on purpose - matches the existing discovery
# timeout and avoids delaying startup discovery further.
#
# NOTE on crashes: a 1s timeout alone doesn't cap how long ONE IP thread
# can spend on a node that is offline - a device with several registers
# to read (e.g. UPS) can rack up several separate 1s timeouts before the
# code moves to the next node. IP_GROUP_TARGET_SECONDS below is enforced
# as a hard per-IP deadline: once an IP thread has spent that long on its
# node list, any remaining nodes for that IP are published as "skipped"
# for this cycle instead of being read, so one bad converter/node can
# never stall its thread indefinitely or drag out the whole cycle.

IP_GROUP_TARGET_SECONDS = 6      # hard per-IP-thread deadline this cycle
MAX_IP_THREADS = 24              # safety cap on concurrent IP threads


def group_devices_by_ip(device_list):
    """
    Groups the flat device list (from flatten_device_list) by (ip, port),
    preserving node order within each IP. Does not modify device_list
    or flatten_device_list() itself.
    """
    groups = {}
    for device_meta in device_list:
        key = (device_meta["ip"], device_meta["port"])
        groups.setdefault(key, []).append(device_meta)
    return groups


def _publish_offline(mqtt_client, ip, device_meta, status="offline"):
    """Small shared helper so offline/skipped payloads are built consistently."""
    payload = {
        "ip": ip,
        "node_id": device_meta["node_id"],
        "device_type": device_meta["device_type"],
        "manufacturer": device_meta["manufacturer"],
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "status": status
    }
    publish_payload(mqtt_client, payload)


def poll_ip_group(mqtt_client, ip, port, devices_for_ip):
    """
    Opens ONE ModbusTcpClient connection to this IP and polls every node
    on it sequentially, reusing the same read_*/build_*_report functions
    used by poll_single_device() - just sharing a single connection
    across nodes instead of reconnecting per node. Publishes each node's
    payload to MQTT_TOPIC exactly as poll_single_device() does, so
    downstream consumers see no difference in payload shape.

    Safety guarantees added here (nothing about UPS/meter detection or
    decoding logic is touched):
      - Explicit SOCKET_TIMEOUT passed to the client (no reliance on
        pymodbus defaults).
      - Hard per-IP deadline (IP_GROUP_TARGET_SECONDS): once exceeded,
        remaining nodes on this IP are marked "skipped" this cycle
        rather than read, so one bad node/converter can't stall the
        thread or the overall cycle.
      - The ENTIRE function body is wrapped in a top-level try/except:
        no exception from this thread (connection errors, decode
        errors, anything unexpected) can ever propagate out and kill
        the thread pool or the process. Worst case, this IP's nodes
        are reported offline for this cycle and the next cycle tries
        again.
    """
    start = time.time()

    try:
        client = ModbusTcpClient(ip, port=port, timeout=SOCKET_TIMEOUT)

        try:
            connected = client.connect()
        except Exception:
            connected = False

        if not connected:
            for device_meta in devices_for_ip:
                safe_call("publish_offline", _publish_offline, mqtt_client, ip, device_meta, "offline")
            return

        for i, device_meta in enumerate(devices_for_ip):
            if time.time() - start >= IP_GROUP_TARGET_SECONDS:
                # Deadline hit - stop reading, mark the rest skipped this cycle.
                for remaining_meta in devices_for_ip[i:]:
                    safe_call("publish_skipped", _publish_offline, mqtt_client, ip, remaining_meta, "skipped_deadline")
                break

            node_id = device_meta["node_id"]
            device_type = device_meta["device_type"]
            manufacturer = device_meta["manufacturer"]
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            payload = {
                "ip": ip,
                "node_id": node_id,
                "device_type": device_type,
                "manufacturer": manufacturer,
                "timestamp": timestamp
            }

            try:
                if device_type == "UPS":
                    raw_registers = read_ups_registers(client, node_id)
                    payload["status"] = "online"
                    payload["ups_report"] = build_ups_report(raw_registers)

                elif device_type == "Energy Meter":
                    raw_registers = read_energy_meter_registers(client, node_id)
                    payload["status"] = "online"
                    payload["energy_report"] = build_energy_meter_report(raw_registers)

                elif device_type == "Energy Meter - Multispan":
                    raw_registers = read_multispan_meter_registers(client, node_id)
                    payload["status"] = "online"
                    payload["meter_report"] = build_multispan_report(raw_registers)

                elif device_type == "Energy Meter - Elmeasure":
                    raw_registers = read_elmeasure_meter_registers(client, node_id)
                    payload["status"] = "online"
                    payload["meter_report"] = build_elmeasure_report(raw_registers)

                else:
                    payload["status"] = "online"

                safe_call("publish_online", publish_payload, mqtt_client, payload)

            except Exception:
                payload["status"] = "offline"
                safe_call("publish_after_read_failure", publish_payload, mqtt_client, payload)

        safe_call("client_close", client.close)

        elapsed = time.time() - start
        if elapsed > IP_GROUP_TARGET_SECONDS:
            print(f"[timing] {ip}: {len(devices_for_ip)} node(s) took {elapsed:.2f}s "
                  f"(target {IP_GROUP_TARGET_SECONDS}s) - SOCKET_TIMEOUT is {SOCKET_TIMEOUT}s, "
                  f"consider tuning if this IP is consistently slow.")

    except Exception as e:
        # Absolute last-resort guard: even a bug in the logic above (not
        # just device/network errors) cannot escape this thread.
        print(f"[safety] poll_ip_group crashed for {ip} but was contained: {e}")


def _load_discovery_data_with_retry(max_wait_seconds=60):
    """
    Loads NODE_DISCOVERY_FILE, retrying with backoff instead of crashing
    if the file is missing, mid-write, or briefly corrupt (e.g. a stale
    JSON from a previous run being replaced). Gives up returning None
    only after max_wait_seconds of retrying, so the caller can decide
    what to do rather than the process dying on a startup race.
    """
    delay = 1
    waited = 0
    while waited < max_wait_seconds:
        try:
            with open(NODE_DISCOVERY_FILE) as f:
                return json.load(f)
        except Exception as e:
            print(f"[safety] could not load {NODE_DISCOVERY_FILE}, retrying in {delay}s: {e}")
            time.sleep(delay)
            waited += delay
            delay = min(delay * 2, 10)
    return None


def continuous_monitor_loop_parallel(mqtt_client):
    """
    Parallel-by-IP replacement for continuous_monitor_loop(). Same
    load-from-node_discovery.json behavior, same per-node polling logic
    and payload shape as before - the only change is that each gateway
    IP now runs in its own thread (poll_ip_group), so all gateway IPs
    are polled concurrently instead of every node being polled one after
    another. Nodes within a single IP remain strictly sequential over
    one shared connection, preserving the original RS485 bus behavior.

    Crash-safety added here (no polling/detection logic touched):
      - Discovery file load retries instead of crashing on a missing/
        corrupt file.
      - Each thread's result is collected with its own try/except, so
        even an unforeseen exception from a thread (poll_ip_group
        already contains its own, but this is defense-in-depth) can't
        stop the rest of the cycle from being processed.
      - The entire per-cycle body is wrapped so one bad cycle logs and
        moves on to the next instead of ending the loop/process.
    """
    discovery_data = _load_discovery_data_with_retry()
    if discovery_data is None:
        print("[safety] no valid node_discovery.json after retrying - "
              "monitoring loop cannot start without a device list.")
        return

    device_list = flatten_device_list(discovery_data)
    ip_groups = group_devices_by_ip(device_list)
    print(f"Loaded {len(device_list)} devices across {len(ip_groups)} IP(s) "
          f"for parallel continuous monitoring.")

    worker_count = min(MAX_IP_THREADS, len(ip_groups) or 1)

    while True:
        try:
            cycle_start = time.time()

            with ThreadPoolExecutor(max_workers=worker_count) as ex:
                futures = [
                    ex.submit(poll_ip_group, mqtt_client, ip, port, devices_for_ip)
                    for (ip, port), devices_for_ip in ip_groups.items()
                ]
                for f in as_completed(futures):
                    safe_call("ip_group_future_result", f.result)

            elapsed = time.time() - cycle_start
            print(f"Full parallel cycle completed in {elapsed:.2f}s "
                  f"across {len(ip_groups)} IP(s).")

            remaining = CYCLE_SECONDS - elapsed
            if remaining > 0:
                time.sleep(remaining)

        except Exception as e:
            # Contains anything unexpected at the cycle level (e.g. a
            # thread pool error) so the loop keeps running instead of
            # exiting the process.
            print(f"[safety] monitoring cycle failed but was contained: {e}")
            time.sleep(2)


def build_mqtt_client_safe(max_delay=30):
    """
    Additive wrapper around build_mqtt_client(): retries with backoff
    instead of crashing if the broker is unreachable at startup (e.g.
    Mosquitto not yet up, network not ready on boot). build_mqtt_client()
    itself is untouched - this only adds retry around calling it.
    """
    delay = 1
    while True:
        client = safe_call("mqtt_connect", build_mqtt_client)
        if client is not None:
            return client
        print(f"[safety] MQTT broker unavailable, retrying in {delay}s")
        time.sleep(delay)
        delay = min(delay * 2, max_delay)


def main():
    discovery_data = safe_call("initial_discovery", run_discovery_and_save)

    mqtt_client = build_mqtt_client_safe()

    if discovery_data:
        safe_call("publish_registry", publish_device_registry, mqtt_client, discovery_data)
    else:
        print("[safety] startup discovery failed - continuing with an empty "
              "registry; continuous_monitor_loop_parallel will retry loading "
              "node_discovery.json on its own.")

    try:
        # Outer auto-recovery loop: continuous_monitor_loop_parallel already
        # contains all foreseeable per-thread/per-cycle failures internally,
        # but if it were ever to return or raise unexpectedly, restart it
        # instead of letting the process exit.
        while True:
            safe_call("continuous_monitor_loop_parallel", continuous_monitor_loop_parallel, mqtt_client)
            print("[safety] monitoring loop exited unexpectedly - restarting in 5s")
            time.sleep(5)
    except KeyboardInterrupt:
        print("Shutting down (keyboard interrupt).")
    finally:
        safe_call("mqtt_loop_stop", mqtt_client.loop_stop)
        safe_call("mqtt_disconnect", mqtt_client.disconnect)


if __name__ == "__main__":
    main()
