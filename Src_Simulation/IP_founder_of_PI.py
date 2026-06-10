# This is a code for checking to the know the PI IP and the network IP
import netifaces
import ipaddress

for interface in netifaces.interfaces():

    try:
        addresses = netifaces.ifaddresses(interface)

        if netifaces.AF_INET in addresses:

            ip_info = addresses[netifaces.AF_INET][0]

            ip = ip_info.get('addr')
            subnet = ip_info.get('netmask')

            # Skip localhost
            if ip == "127.0.0.1":
                continue

            network = ipaddress.IPv4Network(
                f"{ip}/{subnet}",
                strict=False
            )

            print(f"IP Address        : {ip}")
            print(f"Subnet Mask       : {subnet}")
            print(f"Network Address   : {network.network_address}")
            print(f"Broadcast Address : {network.broadcast_address}")
            print(f"Total Hosts       : {network.num_addresses - 2}")

            break

    except:
        pass

