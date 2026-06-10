# This is for modbus discovery throught the IP address active from the active_ips.json, In which we check the MODBUS port open.
# store the output in the modbus_device.json

import json
import socket

INPUT_FILE = "active_ips.json"
OUTPUT_FILE = "modbus_devices.json"

PORT = 502
TIMEOUT = 2

modbus_devices = []

# Read JSON file
with open(INPUT_FILE, "r") as f:
    data = json.load(f)

# Extract IP list
ip_list = data["devices"]

for ip in ip_list:

    print(f"Checking {ip}:{PORT}")

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(TIMEOUT)

    result = sock.connect_ex((ip, PORT))

    if result == 0:

        print(f"[FOUND] Port 502 Open -> {ip}")

        modbus_devices.append({
            "ip": ip,
            "port": PORT,
            "status": "open"
        })

    else:

        print(f"[NOT FOUND] {ip}")

    sock.close()

# Save results
output = {
    "scan_time": data["scan_time"],
    "total_modbus_devices": len(modbus_devices),
    "devices": modbus_devices
}

with open(OUTPUT_FILE, "w") as f:
    json.dump(output, f, indent=4)

print(f"\nSaved {len(modbus_devices)} devices to {OUTPUT_FILE}")

