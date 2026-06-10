# Here we are finding the node connected inside the modbus Port.

import json
import socket

INPUT_FILE = "modbus_devices.json"
OUTPUT_FILE = "node_discovery.json"

results = []

with open(INPUT_FILE, "r") as f:
    data = json.load(f)

for device in data["devices"]:

    ip = device["ip"]
    port = device["port"]

    print(f"\nScanning {ip}:{port}")

    active_nodes = []

    for node in range(1, 248):

        try:

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(1)

            sock.connect((ip, port))

            packet = bytes([
                0,1,
                0,0,
                0,6,
                node,
                3,
                0,0,
                0,1
            ])

            sock.send(packet)

            response = sock.recv(1024)

            if response:

                print(f"Node Found : {node}")

                active_nodes.append(node)

            sock.close()

        except:
            pass

    results.append({
        "ip": ip,
        "port": port,
        "active_nodes": active_nodes
    })

with open(OUTPUT_FILE, "w") as f:
    json.dump(results, f, indent=4)

print("\nDiscovery Complete")
print(json.dumps(results, indent=4))

