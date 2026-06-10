# WHich will create a Fake IP, Node and a Fake resposne message too.

import socket

HOST         = "172.30.129.16"   # your machine's IP
PORT         = 502
ACTIVE_NODES = [1, 3, 5, 20, 40, 122, 200, 231]

server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind((HOST, PORT))
server.listen(5)

print(f"Fake Modbus Server Running on {HOST}:{PORT}")
print(f"Active Nodes : {ACTIVE_NODES}")

while True:
    conn, addr = server.accept()
    try:
        data = conn.recv(1024)

        if len(data) >= 8:
            # Parse request
            trans_id  = (data[0] << 8) | data[1]   # bytes 0-1
            unit_id   = data[6]                      # byte 6
            func_code = data[7]                      # byte 7

            print(f"  Request from {addr[0]} → Node {unit_id}  FC{func_code:02X}")

            if unit_id in ACTIVE_NODES:
                # -----------------------------------------------
                # Build a proper FC03 response
                # Returns 1 register with value = unit_id * 10
                # so you can see real data in Stage 3
                # -----------------------------------------------
                register_value = unit_id * 10      # fake but readable value
                reg_high = (register_value >> 8) & 0xFF
                reg_low  =  register_value & 0xFF

                response = bytes([
                    (trans_id >> 8) & 0xFF,  # Transaction ID high
                    trans_id & 0xFF,          # Transaction ID low
                    0x00, 0x00,               # Protocol ID
                    0x00, 0x05,               # Length (5 bytes follow)
                    unit_id,                  # Unit ID
                    0x03,                     # Function code FC03
                    0x02,                     # Byte count (2 bytes = 1 register)
                    reg_high,                 # Register value high byte
                    reg_low                   # Register value low byte
                ])

                conn.send(response)
                print(f"  Node {unit_id:>3} → Responded  reg[0] = {register_value}")

            else:
                # -----------------------------------------------
                # Send Modbus Exception — node not present
                # Exception code 02 = illegal data address
                # -----------------------------------------------
                response = bytes([
                    (trans_id >> 8) & 0xFF,
                    trans_id & 0xFF,
                    0x00, 0x00,
                    0x00, 0x03,
                    unit_id,
                    0x83,           # FC03 + 0x80 = exception
                    0x02            # exception code 02
                ])
                conn.send(response)
                print(f"  Node {unit_id:>3} → Exception sent (not in active list)")

    except Exception as e:
        print(f"  Error: {e}")

    conn.close()


