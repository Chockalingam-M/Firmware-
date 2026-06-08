# Only the data is sent from the local to cloud. But when internet is not  
# available, we have not made a SQLite

import sqlite3
import socket
from paho.mqtt import client as mqtt_client

# LOCAL MQTT BROKER

LOCAL_BROKER = "localhost"
LOCAL_PORT = 1883
LOCAL_TOPIC = "ups/data"

# CLOUD MQTT BROKER

CLOUD_BROKER = "broker.emqx.io"
CLOUD_PORT = 1883
CLOUD_TOPIC = "ups/data"

USERNAME = "lingam"
PASSWORD = "zxcvbnm"

# SQLITE DATABASE

DB_FILE = "pending.db"


def create_database():

    conn = sqlite3.connect(DB_FILE)

    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS pending_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            topic TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    conn.commit()
    conn.close()

    print("Database Ready")


# INTERNET CHECK

def internet_available():

    try:
        socket.create_connection(
            ("8.8.8.8", 53),
            timeout=3
        )

        return True

    except OSError:

        return False


# SAVE MESSAGE TO SQLITE

def save_to_db(topic, payload):

    conn = sqlite3.connect(DB_FILE)

    cursor = conn.cursor()

    cursor.execute(
        """
        INSERT INTO pending_messages
        (topic, payload)
        VALUES (?, ?)
        """,
        (topic, payload)
    )

    conn.commit()
    conn.close()

    print("Saved to SQLite")


# CLOUD MQTT CLIENT

cloud_client = mqtt_client.Client(
    mqtt_client.CallbackAPIVersion.VERSION1,
    "cloud_sender"
)

cloud_client.username_pw_set(
    USERNAME,
    PASSWORD
)


def connect_cloud():

    try:

        cloud_client.connect(
            CLOUD_BROKER,
            CLOUD_PORT,
            keepalive=60
        )

        cloud_client.loop_start()

        print("Connected to Cloud Broker")

    except Exception as e:

        print("Cloud Connection Failed")
        print(e)


# LOCAL MQTT CALLBACK

def on_message(client, userdata, msg):

    payload = msg.payload.decode()

    print("\n------------------------")
    print("Message Received")
    print("Topic :", msg.topic)
    print("Payload :", payload)

    if internet_available():

        print("Internet Available")

        result = cloud_client.publish(
            CLOUD_TOPIC,
            payload
        )

        status = result[0]

        if status == 0:

            print("Sent to Cloud Successfully")

        else:

            print("Cloud Publish Failed")

            save_to_db(
                msg.topic,
                payload
            )

    else:

        print("No Internet")

        save_to_db(
            msg.topic,
            payload
        )


# LOCAL MQTT CLIENT

def start_local_subscriber():

    local_client = mqtt_client.Client(
        mqtt_client.CallbackAPIVersion.VERSION1,
        "local_subscriber"
    )

    local_client.on_message = on_message

    local_client.connect(
        LOCAL_BROKER,
        LOCAL_PORT,
        keepalive=60
    )

    local_client.subscribe(
        LOCAL_TOPIC
    )

    print("Subscribed to Local Topic:", LOCAL_TOPIC)

    local_client.loop_forever()


# MAIN

def main():

    create_database()

    connect_cloud()

    start_local_subscriber()


if __name__ == "__main__":

    main()

