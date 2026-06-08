# This is a dummy value create for checking whether the JSON file is working
# Fine or not. For checking purpose. will be made to run parallel to check_3

import json
import time
import random
from datetime import datetime
from paho.mqtt import client as mqtt_client

# ==========================================
# MQTT SETTINGS
# ==========================================

BROKER = "localhost"
PORT = 1883
TOPIC = "ups/data"

client = mqtt_client.Client()
client.connect(BROKER, PORT)

print("Publisher Started...")

while True:

    data = {}

    # Simulate sensors arriving every 1 second

    data["temperature"] = round(random.uniform(25, 40), 1)
    time.sleep(1)

    data["humidity"] = round(random.uniform(40, 80), 1)
    time.sleep(1)

    data["voltage"] = round(random.uniform(220, 240), 1)
    time.sleep(1)

    data["current"] = round(random.uniform(1, 10), 2)
    time.sleep(1)

    # Create JSON packet

    data["device_id"] = "UPS001"
    data["timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    payload = json.dumps(data)

    # Publish to local broker
    result = client.publish(TOPIC, payload)

    if result.rc == 0:
        print("\nPublished Successfully")
        print(payload)
    else:
        print("Publish Failed")

    # Wait before next packet
    time.sleep(5)

