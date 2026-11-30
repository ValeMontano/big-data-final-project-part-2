import argparse
import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


parser = argparse.ArgumentParser()
parser.add_argument("--records", type=int, default=0)
args = parser.parse_args()

sensors = [
    ("sensor-01", "laboratory", 20, 29),
    ("sensor-02", "laboratory", 20, 29),
    ("sensor-03", "garden", 18, 35),
    ("sensor-04", "garden", 18, 35),
    ("sensor-05", "storage", 16, 24),
    ("sensor-06", "storage", 16, 24),
]

topic = "valentina-sensor-readings"
producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BROKER", "kafka:9093"),
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

count = 0
try:
    while args.records == 0 or count < args.records:
        sensor_id, location, minimum, maximum = random.choice(sensors)
        reading = {
            "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "sensor_id": sensor_id,
            "location": location,
            "temperature_c": round(random.uniform(minimum, maximum), 2),
            "humidity_pct": round(random.uniform(35, 75), 2),
        }
        producer.send(topic, key=sensor_id, value=reading)
        producer.flush()
        count += 1
        print(f"[{count}] {json.dumps(reading)}", flush=True)
        time.sleep(2)
except KeyboardInterrupt:
    print("Producer stopped.")
finally:
    producer.close()
