from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

print("Sending sensor data...")

while True:
    data = {
        "container_id": random.choice(["C001", "C002", "C003"]),
        "temperature": round(random.uniform(2, 10), 2),
        "humidity": round(random.uniform(60, 90), 2),
        "vibration": round(random.uniform(0.1, 1.0), 2),
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }

    producer.send("container-data", value=data)
    print(data)

    time.sleep(2)