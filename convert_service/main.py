import os, json, time, glob
from google.cloud import pubsub_v1
from google.api_core.exceptions import AlreadyExists

# Credentials
json_files = glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = json_files[0]

project_id   = os.environ.get("GCP_PROJECT")
sub_id       = os.environ.get("CONVERT_SUB_ID", "convert-sub")
topic_name   = os.environ.get("TOPIC_NAME", "smart-meter")

publisher    = pubsub_v1.PublisherClient()
subscriber   = pubsub_v1.SubscriberClient()
topic_path   = publisher.topic_path(project_id, topic_name)
sub_path     = subscriber.subscription_path(project_id, sub_id)

# Create filtered subscription
try:
    subscriber.create_subscription(request={
        "name": sub_path,
        "topic": topic_path,
        "filter": 'attributes.function = "filtered_reading"'
    })
    print(f"Subscription {sub_id} created.")
except AlreadyExists:
    print(f"Subscription {sub_id} already exists.")

def callback(message):
    data = json.loads(message.data.decode("utf-8"))
    message.ack()
    print(f"Received: {data}")
    # Convert units
    data["pressure_psi"] = round(float(data["pressure_kpa"]) / 6.895, 4)
    data["temperature_f"] = round(float(data["temperature_c"]) * 1.8 + 32, 4)
    del data["pressure_kpa"]
    del data["temperature_c"]
    # Republish with new attribute
    publisher.publish(topic_path,
                      json.dumps(data).encode("utf-8"),
                      function="converted_reading")
    print(f"Converted and forwarded: {data}")

streaming_pull_future = subscriber.subscribe(sub_path, callback=callback)
print(f"Listening on {sub_path}..")
streaming_pull_future.result()
