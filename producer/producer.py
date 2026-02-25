import json, random, time, glob, os
from google.cloud import pubsub_v1

json_files = glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = json_files[0]

PROJECT_ID = "aqueous-tesla-487005-q1"
TOPIC_NAME = "smart-meter"

publisher  = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_NAME)

meter_ids = [f"meter_{i}" for i in range(1, 6)]

def generate_reading():
    # ~20% chance of None values to test filtering
    pressure = round(random.uniform(100, 500), 2) if random.random() > 0.2 else None
    temperature = round(random.uniform(-10, 50), 2) if random.random() > 0.2 else None
    return {
        "meter_id": random.choice(meter_ids),
        "pressure_kpa": pressure,
        "temperature_c": temperature,
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
    }

print("Starting producer...")
for i in range(20):
    reading = generate_reading()
    publisher.publish(topic_path,
                      json.dumps(reading).encode("utf-8"),
                      function="raw_reading")
    print(f"Published: {reading}")
    time.sleep(1)

print("Done.")
