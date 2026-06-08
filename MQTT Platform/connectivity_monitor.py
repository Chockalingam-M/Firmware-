# The code is just checking whether the cloud is connected or Not

from paho.mqtt import client as mqtt_client

# Local Broker
LOCAL_BROKER = "localhost"
LOCAL_PORT = 1883
LOCAL_TOPIC = "ups/data"

# Cloud Broker
CLOUD_BROKER = "broker.emqx.io"
CLOUD_PORT = 1883
CLOUD_TOPIC = "ups/data"

USERNAME = "lingam"
PASSWORD = "zxcvbnm"

# Cloud Publisher
cloud_client = mqtt_client.Client(
    mqtt_client.CallbackAPIVersion.VERSION1,
    "cloud_sender"
)

cloud_client.username_pw_set(
    USERNAME,
    PASSWORD
)

cloud_client.connect(
    CLOUD_BROKER,
    CLOUD_PORT
)

cloud_client.loop_start()

# Callback
def on_message(client, userdata, msg):

    payload = msg.payload.decode()

    print(f"Received Local: {payload}")

    result = cloud_client.publish(
        CLOUD_TOPIC,
        payload
    )

    if result[0] == 0:
        print("Sent to Cloud")
    else:
        print("Failed to send")

# Local Subscriber
local_client = mqtt_client.Client(
    mqtt_client.CallbackAPIVersion.VERSION1,
    "local_subscriber"
)

local_client.on_message = on_message

local_client.connect(
    LOCAL_BROKER,
    LOCAL_PORT
)

local_client.subscribe(
    LOCAL_TOPIC
)

print("Bridge Running...")

local_client.loop_forever()

