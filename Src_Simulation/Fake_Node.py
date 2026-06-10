# This is a code for creating a fake IP local server and inside it as a Node device. 

import socket
import struct

HOST = "172.30.129.16"
PORT = 502

ACTIVE_NODES = [5, 23,70,122]

server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.bind((HOST, PORT))
server.listen(5)

print(f"Fake Modbus Server Running on {HOST}:{PORT}")
print(f"Active Nodes: {ACTIVE_NODES}")

while True:

    conn, addr = server.accept()

    try:
        data = conn.recv(1024)

        if len(data) >= 7:

            unit_id = data[6]

            print(f"Request for Node {unit_id}")

            if unit_id in ACTIVE_NODES:

                response = bytearray(data[:7])

                conn.send(response)

                print(f"Node {unit_id} Responded")

            else:
                print(f"Node {unit_id} Not Present")

    except Exception as e:
        print(e)

    conn.close()


