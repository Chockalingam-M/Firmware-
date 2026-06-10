"""

Stage 1 : Network Scan    — TCP port 502 check across subnet
Stage 2 : Node Scan       — Modbus packet per slave ID (1–247)
Stage 3 : Register Verify — Read holding registers to confirm live data

Output  : modbus_discovery_results.json
"""

import socket
import ipaddress
import json
import netifaces
from datetime import datetime

# ==========================================
# CONFIGURATION
# ==========================================

MODBUS_PORT        = 502
TCP_TIMEOUT        = 1.0        # seconds — TCP connect handshake
MODBUS_TIMEOUT     = 1.0        # seconds — Modbus response wait
NODE_RANGE         = range(1, 248)
VERIFY_REGISTER    = 0          # start register for Stage 3 verify read
VERIFY_COUNT       = 1          # number of registers to read
OUTPUT_FILE        = "modbus_discovery_results.json"


# ==========================================
# STAGE 1 : NETWORK SCAN (TCP Port 502)
# ==========================================

def get_network_info():
    """
    Read Pi IP address and subnet mask from active network interface.
    Skips loopback (lo). Returns (ip, mask) or (None, None).
    """
    for iface in netifaces.interfaces():
        if iface == "lo":
            continue
        try:
            addrs = netifaces.ifaddresses(iface)
            if netifaces.AF_INET in addrs:
                info = addrs[netifaces.AF_INET][0]
                ip   = info.get("addr")
                mask = info.get("netmask")
                if ip and mask:
                    return ip, mask
        except Exception:
            pass
    return None, None


def check_port_502(ip):
    """
    Attempt TCP 3-way handshake on port 502.

    Why this works better than ping:
      - Ping uses ICMP — many industrial devices block ICMP by default.
      - Port 502 is the IANA-assigned Modbus TCP port.
        If port 502 responds, the device is a Modbus TCP device — guaranteed.
      - We don't send any Modbus data yet. The handshake alone confirms
        the device is alive and Modbus service is running.

    Returns True if port 502 is open, False otherwise.
    """
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(TCP_TIMEOUT)
        result = sock.connect_ex((str(ip), MODBUS_PORT))
        sock.close()
        return result == 0
    except Exception:
        return False


def stage1_network_scan(pi_ip, subnet_mask):
    """
    Scan every host in the Pi's subnet for open port 502.
    Skips the Pi's own IP.
    Returns list of dicts: [{"ip": "...", "port": 502}, ...]
    """
    network = ipaddress.IPv4Network(f"{pi_ip}/{subnet_mask}", strict=False)

    print(f"\n{'='*50}")
    print(f"  STAGE 1 : NETWORK SCAN")
    print(f"{'='*50}")
    print(f"  Subnet  : {network}")
    print(f"  Method  : TCP port 502 handshake (no ping)")
    print(f"  Timeout : {TCP_TIMEOUT}s per host")
    print(f"{'-'*50}")

    candidates = []

    for host in network.hosts():
        ip = str(host)
        if ip == pi_ip:
            continue

        print(f"  Probing {ip:>16}:502 ...", end=" ", flush=True)

        if check_port_502(ip):
            print("OPEN  ✓")
            candidates.append({"ip": ip, "port": MODBUS_PORT})
        else:
            print("closed")

    print(f"{'-'*50}")
    print(f"  Found {len(candidates)} device(s) with port 502 open")

    return candidates


# ==========================================
# STAGE 2 : NODE SCAN (Slave ID Discovery)
# ==========================================

def build_modbus_packet(transaction_id, slave_id):
    """
    Build a Modbus TCP ADU (Application Data Unit) for FC03.

    Modbus TCP Frame Layout (10 bytes total):
    ┌─────────────────┬──────────────────────────────────────────┐
    │ MBAP Header (6B)│ PDU (4B)                                 │
    ├────────┬────────┼────────┬─────────┬──────────┬───────────┤
    │Trans ID│Proto ID│ Length │ Unit ID │ Func Code│ Addr+Count│
    │  2B    │  2B    │  2B    │   1B    │    1B    │    4B     │
    └────────┴────────┴────────┴─────────┴──────────┴───────────┘

    - Transaction ID : echoed back in response for matching
    - Protocol ID    : always 0x0000 for Modbus TCP
    - Length         : bytes that follow (Unit ID + PDU = 6)
    - Unit ID        : slave / node ID being queried
    - Function 0x03  : Read Holding Registers
    - Address 0x0000 : start at register 0
    - Count 0x0001   : read 1 register
    """
    return bytes([
        (transaction_id >> 8) & 0xFF,
        transaction_id & 0xFF,
        0x00, 0x00,
        0x00, 0x06,
        slave_id,
        0x03,
        0x00, 0x00,
        0x00, 0x01
    ])


def is_valid_modbus_response(response, transaction_id, slave_id):
    """
    Validate Modbus TCP response bytes.

    Returns (is_valid: bool, note: str)

    Exception response (0x83) still means the NODE EXISTS —
    just that this register address is restricted.
    """
    if len(response) < 9:
        return False, "response too short"

    resp_tid = (response[0] << 8) | response[1]
    if resp_tid != transaction_id:
        return False, f"transaction ID mismatch"

    if response[2] != 0x00 or response[3] != 0x00:
        return False, "invalid protocol ID"

    if response[6] != slave_id:
        return False, "unit ID mismatch"

    func_code = response[7]

    if func_code == 0x03:
        return True, "success"

    if func_code == 0x83:
        exc = response[8] if len(response) > 8 else 0
        exc_meanings = {
            1: "illegal function",
            2: "illegal data address",
            3: "illegal data value",
            4: "device failure"
        }
        return True, f"exception {exc} ({exc_meanings.get(exc, 'unknown')}) — node alive"

    return False, f"unexpected function code 0x{func_code:02X}"


def stage2_node_scan(candidates):
    """
    For each candidate IP:port from Stage 1, send Modbus FC03 packets
    for every slave ID from 1 to 247. Collect all responding node IDs.
    Returns updated list with 'active_nodes' added to each device.
    """
    print(f"\n{'='*50}")
    print(f"  STAGE 2 : NODE SCAN")
    print(f"{'='*50}")
    print(f"  Node range : 1 to 247")
    print(f"  Timeout    : {MODBUS_TIMEOUT}s per node")

    results = []

    for device in candidates:
        ip   = device["ip"]
        port = device["port"]

        print(f"\n  Scanning {ip}:{port}")
        print(f"  {'-'*44}")

        active_nodes = []

        for node in NODE_RANGE:
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(MODBUS_TIMEOUT)
                sock.connect((ip, port))

                tid    = node
                packet = build_modbus_packet(tid, node)
                sock.sendall(packet)

                response = sock.recv(1024)
                sock.close()

                valid, note = is_valid_modbus_response(response, tid, node)

                if valid:
                    print(f"    Node {node:>3} : FOUND  [{note}]")
                    active_nodes.append(node)

            except socket.timeout:
                pass
            except ConnectionRefusedError:
                print(f"    {ip}:{port} connection refused — stopping")
                break
            except Exception:
                pass

        print(f"\n  → {len(active_nodes)} node(s) found: {active_nodes}")

        results.append({
            "ip"           : ip,
            "port"         : port,
            "active_nodes" : active_nodes,
            "total_nodes"  : len(active_nodes)
        })

    return results


# ==========================================
# STAGE 3 : REGISTER VERIFY (Live Data Confirm)
# ==========================================

def read_register(ip, port, slave_id, register, count):
    """
    Send FC03 Read Holding Registers request.
    Returns register values as list of ints, or None on failure.
    """
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(MODBUS_TIMEOUT)
        sock.connect((ip, port))

        tid = 0xAB
        packet = bytes([
            (tid >> 8) & 0xFF,
            tid & 0xFF,
            0x00, 0x00,
            0x00, 0x06,
            slave_id,
            0x03,
            (register >> 8) & 0xFF,
            register & 0xFF,
            (count >> 8) & 0xFF,
            count & 0xFF
        ])

        sock.sendall(packet)
        response = sock.recv(1024)
        sock.close()

        if len(response) < 9:
            return None

        if response[7] != 0x03:
            return None

        byte_count = response[8]
        data_bytes = response[9: 9 + byte_count]

        values = []
        for i in range(0, len(data_bytes) - 1, 2):
            value = (data_bytes[i] << 8) | data_bytes[i + 1]
            values.append(value)

        return values

    except Exception:
        return None


def stage3_register_verify(node_results):
    """
    For each confirmed node from Stage 2, attempt a register read.
    Marks each node as 'verified' if real data is returned.
    Returns final results with register verification added.
    """
    print(f"\n{'='*50}")
    print(f"  STAGE 3 : REGISTER VERIFY")
    print(f"{'='*50}")
    print(f"  Register : {VERIFY_REGISTER} (holding register 0)")
    print(f"  Count    : {VERIFY_COUNT} register(s)")

    final_results = []

    for device in node_results:
        ip       = device["ip"]
        port     = device["port"]
        nodes    = device["active_nodes"]
        verified = []

        print(f"\n  Verifying {ip}:{port}")
        print(f"  {'-'*44}")

        for node in nodes:
            values = read_register(ip, port, node, VERIFY_REGISTER, VERIFY_COUNT)

            if values is not None:
                print(f"    Node {node:>3} : VERIFIED  reg[{VERIFY_REGISTER}] = {values}")
                verified.append({
                    "slave_id"        : node,
                    "verified"        : True,
                    "register_sample" : {
                        "address" : VERIFY_REGISTER,
                        "values"  : values
                    }
                })
            else:
                print(f"    Node {node:>3} : node alive, register not readable")
                verified.append({
                    "slave_id"        : node,
                    "verified"        : False,
                    "register_sample" : None
                })

        final_results.append({
            "ip"    : ip,
            "port"  : port,
            "nodes" : verified
        })

    return final_results


# ==========================================
# SAVE RESULTS
# ==========================================

def save_results(pi_ip, subnet_mask, final_results):
    total_devices  = len(final_results)
    total_nodes    = sum(len(d["nodes"]) for d in final_results)
    verified_nodes = sum(
        sum(1 for n in d["nodes"] if n["verified"])
        for d in final_results
    )

    output = {
        "scan_time"      : datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "pi_ip"          : pi_ip,
        "subnet_scanned" : str(
            ipaddress.IPv4Network(f"{pi_ip}/{subnet_mask}", strict=False)
        ),
        "summary" : {
            "total_gateways" : total_devices,
            "total_nodes"    : total_nodes,
            "verified_nodes" : verified_nodes,
        },
        "devices" : final_results
    }

    with open(OUTPUT_FILE, "w") as f:
        json.dump(output, f, indent=4)

    return output["summary"]


# ==========================================
# MAIN
# ==========================================

def main():
    print("\n" + "=" * 50)
    print("  MODBUS TCP DISCOVERY — 3-STAGE PIPELINE")
    print("=" * 50)
    print("  Stage 1 : Network scan  (TCP port 502)")
    print("  Stage 2 : Node scan     (Slave IDs 1–247)")
    print("  Stage 3 : Register read (Live data verify)")
    print("=" * 50)

    pi_ip, subnet_mask = get_network_info()
    if not pi_ip:
        print("\n  ERROR: No active network interface found.")
        return

    print(f"\n  Pi IP       : {pi_ip}")
    print(f"  Subnet Mask : {subnet_mask}")

    # Stage 1
    candidates = stage1_network_scan(pi_ip, subnet_mask)
    if not candidates:
        print("\n  No Modbus devices found on network. Exiting.")
        return

    # Stage 2
    node_results = stage2_node_scan(candidates)
    total_nodes  = sum(d["total_nodes"] for d in node_results)
    if total_nodes == 0:
        print("\n  No active Modbus nodes found. Exiting.")
        return

    # Stage 3
    final_results = stage3_register_verify(node_results)

    # Save
    summary = save_results(pi_ip, subnet_mask, final_results)

    print(f"\n{'='*50}")
    print(f"  DISCOVERY COMPLETE")
    print(f"{'='*50}")
    print(f"  Gateways found   : {summary['total_gateways']}")
    print(f"  Nodes found      : {summary['total_nodes']}")
    print(f"  Nodes verified   : {summary['verified_nodes']}")
    print(f"  Results saved to : {OUTPUT_FILE}")
    print(f"{'='*50}\n")


if __name__ == "__main__":
    main()

