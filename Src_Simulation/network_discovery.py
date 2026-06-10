# Which Scan a Entire network, by the current PI Network. Then it scan the network and finding the active device. 
# The Active device are stored in active_ips.json 

import socket
import ipaddress
import subprocess
import json
from datetime import datetime
import netifaces


# ==========================================
# GET PI IP ADDRESS AND SUBNET MASK
# ==========================================

def get_network_info():

    interfaces = netifaces.interfaces()

    for iface in interfaces:

        if iface == "lo":
            continue

        try:
            addrs = netifaces.ifaddresses(iface)

            if netifaces.AF_INET in addrs:

                ip_info = addrs[netifaces.AF_INET][0]

                ip_address = ip_info["addr"]
                subnet_mask = ip_info["netmask"]

                return ip_address, subnet_mask

        except:
            pass

    return None, None


# ==========================================
# PING FUNCTION
# ==========================================

def ping_host(ip):

    try:

        result = subprocess.run(
            ["ping", "-c", "1", "-W", "1", str(ip)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL
        )

        return result.returncode == 0

    except:
        return False


# ==========================================
# NETWORK SCAN
# ==========================================

def scan_network(ip_address, subnet_mask):

    network = ipaddress.IPv4Network(
        f"{ip_address}/{subnet_mask}",
        strict=False
    )

    active_ips = []

    print(f"\nScanning Network: {network}")
    print("Please wait...\n")

    for host in network.hosts():

        host_ip = str(host)

        if ping_host(host_ip):

            print(f"Active: {host_ip}")
            active_ips.append(host_ip)

    return active_ips


# ==========================================
# SAVE RESULTS
# ==========================================

def save_results(active_ips):

    data = {
        "scan_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "total_devices": len(active_ips),
        "devices": active_ips
    }

    with open("active_ips.json", "w") as file:
        json.dump(data, file, indent=4)

    print("\nResults saved to active_ips.json")


# ==========================================
# MAIN
# ==========================================

def main():

    ip_address, subnet_mask = get_network_info()

    if not ip_address:

        print("No active network found")
        return

    print("\n==============================")
    print("NETWORK DISCOVERY")
    print("==============================")

    print(f"Pi IP Address : {ip_address}")
    print(f"Subnet Mask   : {subnet_mask}")

    active_ips = scan_network(ip_address, subnet_mask)

    print("\n==============================")
    print(f"Total Active Devices : {len(active_ips)}")
    print("==============================")

    save_results(active_ips)


if __name__ == "__main__":
    main()

