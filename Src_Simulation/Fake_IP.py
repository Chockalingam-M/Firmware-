# Which is used to simulate the Fake IP, In the local IP Network. With the port of 502.

import socket

HOST = "172.30.129.16"
PORT = 502

server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.bind((HOST, PORT))
server.listen(5)

print(f"Listening on {HOST}:{PORT}")

while True:
    conn, addr = server.accept()
    print(f"Connection from {addr}")
    conn.close()


