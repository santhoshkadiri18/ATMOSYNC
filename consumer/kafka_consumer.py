from kafka import KafkaConsumer
import json
import csv
import os

consumer = KafkaConsumer(
    "container-data",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

file_exists = os.path.isfile("data/container_data.csv")

with open("data/container_data.csv", "a", newline="") as file:
    writer = csv.writer(file)

    if not file_exists:
        writer.writerow([
            "container_id",
            "temperature",
            "humidity",
            "vibration",
            "timestamp"
        ])

    print("Listening for sensor data...\n")

    for message in consumer:
        data = message.value

        writer.writerow([
            data["container_id"],
            data["temperature"],
            data["humidity"],
            data["vibration"],
            data["timestamp"]
        ])

        file.flush()

        print(data)