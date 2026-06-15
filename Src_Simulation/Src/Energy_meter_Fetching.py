
"""
Masibus EM2140 Single Phase Monitor
----------------------------------

Monitors only the important parameters:

- Frequency
- Voltage (L1)
- Current (L1)
- Power Factor
- Active Power
- EB Energy
- DG Energy
- EB/DG Source Status
- Runtime Information

Compatible with pymodbus 3.x
"""

from pymodbus.client import ModbusTcpClient
import struct

# ==========================================================
# CONFIGURATION
# ==========================================================

IP_ADDRESS = "192.168.5.110"
PORT = 502
DEVICE_ID = 4


# ==========================================================
# FLOAT DECODER
# ==========================================================

def decode_float(registers, index):
    return struct.unpack(
        ">f",
        struct.pack(
            ">HH",
            registers[index],
            registers[index + 1]
        )
    )[0]


# ==========================================================
# CONNECT
# ==========================================================

client = ModbusTcpClient(IP_ADDRESS, port=PORT)

if not client.connect():
    print("Connection Failed")
    exit()


# ==========================================================
# READ MAIN MEASUREMENT BLOCK
# 30001 - 30088
# ==========================================================

measure = client.read_input_registers(
    address=0,
    count=88,
    device_id=DEVICE_ID
)

if measure.isError():
    print(measure)
    client.close()
    exit()

m = measure.registers


# ==========================================================
# READ RUNTIME
# 30301 - 30307
# ==========================================================

runtime = client.read_input_registers(
    address=300,
    count=7,
    device_id=DEVICE_ID
)

runtime_data = runtime.registers if not runtime.isError() else [0] * 7


client.close()


# ==========================================================
# DECODE REQUIRED PARAMETERS
# ==========================================================

frequency = decode_float(m, 0)

power_factor = decode_float(m, 8)

voltage = decode_float(m, 10)

current = decode_float(m, 24)

active_power = decode_float(m, 40)

eb_energy = decode_float(m, 64)

dg_energy = decode_float(m, 66)

source = decode_float(m, 86)


# ==========================================================
# EB / DG STATUS
# ==========================================================

if source == 0:
    power_source = "EB Running"
elif source == 1:
    power_source = "DG Running"
else:
    power_source = f"Unknown ({source})"


# ==========================================================
# PRINT
# ==========================================================

print()
print("========================================")
print("      MASIBUS ENERGY METER")
print("========================================")

print()
print(f"Device ID         : {DEVICE_ID}")

print()
print(f"Power Source      : {power_source}")

print()
print("------------- ELECTRICAL -------------")

print(f"Voltage           : {voltage:.2f} V")
print(f"Current           : {current:.3f} A")
print(f"Frequency         : {frequency:.2f} Hz")
print(f"Power Factor      : {power_factor:.3f}")

print()
print("------------- POWER ------------------")

print(f"Active Power      : {active_power:.2f} W")

print()
print("------------- ENERGY -----------------")

print(f"EB Energy         : {eb_energy:.3f} kWh")
print(f"DG Energy         : {dg_energy:.3f} kWh")

print()
print("------------- RUNTIME ----------------")

print(f"ON Hours          : {runtime_data[0]}")
print(f"ON Minutes        : {runtime_data[1]}")

print(f"EB Hours          : {runtime_data[2]}")
print(f"EB Minutes        : {runtime_data[3]}")

print(f"DG Hours          : {runtime_data[4]}")
print(f"DG Minutes        : {runtime_data[5]}")

print(f"Power Interrupts  : {runtime_data[6]}")

print()
print("========================================")
