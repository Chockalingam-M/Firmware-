# Final Program for the MQTT cloud Broker, Everything workig fine. 
# There is a problem with Local SQLite to cloud Push. But all fine
import json
import sqlite3
import socket
import threading
import time
from datetime import datetime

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

# SQLITE
DB_FILE = "pending.db"

# BATCH SETTINGS
BATCH_SIZE = 10
CHECK_INTERVAL = 5

# DATABASE

def create_database():

    conn = sqlite3.connect(DB_FILE)

    cursor = conn.cursor()

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS pending_messages (

        id INTEGER PRIMARY KEY AUTOINCREMENT,

        topic TEXT NOT NULL,

        payload TEXT NOT NULL,

        created_at TEXT NOT NULL

    )
    """)

    conn.commit()
    conn.close()

    print("Database Ready")


def save_to_db(topic, payload):

    timestamp = datetime.utcnow().isoformat()

    conn = sqlite3.connect(DB_FILE)

    cursor = conn.cursor()

    cursor.execute(
        """
        INSERT INTO pending_messages
        (topic, payload, created_at)
        VALUES (?, ?, ?)
        """,
        (
            topic,
            payload,
            timestamp
        )
    )

    conn.commit()
    conn.close()

    print("Saved to SQLite")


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


# CLOUD CLIENT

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


# DIRECT CLOUD PUBLISH

def publish_to_cloud(payload):

    try:

        result = cloud_client.publish(
            CLOUD_TOPIC,
            payload,
            qos=1
        )

        return result.rc == mqtt_client.MQTT_ERR_SUCCESS

    except Exception as e:

        print("Publish Error:", e)

        return False


# BATCH UPLOAD

def flush_pending_messages():

    if not internet_available():
        return

    conn = sqlite3.connect(DB_FILE)

    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT
            id,
            topic,
            payload,
            created_at
        FROM pending_messages
        ORDER BY id ASC
        LIMIT ?
        """,
        (BATCH_SIZE,)
    )

    rows = cursor.fetchall()

    if len(rows) == 0:

        conn.close()
        return

    batch = []

    ids_to_delete = []

    for row in rows:

        row_id = row[0]
        payload = row[2]
        timestamp = row[3]

        try:

            payload_json = json.loads(payload)

        except:

            payload_json = payload

        batch.append(
            {
                "timestamp": timestamp,
                "payload": payload_json
            }
        )

        ids_to_delete.append(row_id)

    batch_message = json.dumps(
        {
            "batch": batch
        }
    )

    try:

        result = cloud_client.publish(
            CLOUD_TOPIC,
            batch_message,
            qos=1
        )

        if result.rc == mqtt_client.MQTT_ERR_SUCCESS:

            print(
                f"Uploaded {len(batch)} messages"
            )

            cursor.executemany(
                """
                DELETE FROM pending_messages
                WHERE id = ?
                """,
                [(x,) for x in ids_to_delete]
            )

            conn.commit()

        else:

            print("Batch Upload Failed")

    except Exception as e:

        print("Batch Upload Error:", e)

    conn.close()


# BACKGROUND WORKER

def pending_message_worker():

    while True:

        try:

            flush_pending_messages()

        except Exception as e:

            print("Worker Error:", e)

        time.sleep(CHECK_INTERVAL)


# LOCAL MQTT CALLBACK

def on_message(client, userdata, msg):

    payload = msg.payload.decode()

    print("\n------------------------")
    print("Message Received")
    print("Topic :", msg.topic)
    print("Payload :", payload)

    if internet_available():

        print("Internet Available")

        success = publish_to_cloud(
            payload
        )

        if success:

            print(
                "Sent to Cloud Successfully"
            )

        else:

            print(
                "Cloud Publish Failed"
            )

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


# LOCAL MQTT SUBSCRIBER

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

    print(
        "Subscribed to Local Topic:",
        LOCAL_TOPIC
    )

    local_client.loop_forever()


# MAIN
def main():

    create_database()

    connect_cloud()

    threading.Thread(
        target=pending_message_worker,
        daemon=True
    ).start()

    start_local_subscriber()


if __name__ == "__main__":

    main()

