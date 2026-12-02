
import os
import json
import time
import random
import uuid

from datetime import datetime, timezone
from dotenv import load_dotenv
from confluent_kafka import Producer

# Load environment variables
load_dotenv()

# Redpanda configuration
config = {
    "bootstrap.servers": os.getenv("REDPANDA_BOOTSTRAP"),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-256",
    "sasl.username": os.getenv("REDPANDA_USERNAME"),
    "sasl.password": os.getenv("REDPANDA_PASSWORD"),
}

# Create producer
producer = Producer(config)

TOPIC = "orders"


# Callback to check delivery status
def delivery_report(err, message):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Order sent successfully | "
            f"Topic: {message.topic()} | "
            f"Partition: {message.partition()}"
        )


# Generate order events continuously
try:
    print("Starting order producer... Press Ctrl+C to stop.")

    while True:
        order = {
            "order_id": str(uuid.uuid4()),
            "customer_id": random.randint(1000, 9999),
            "product": random.choice(
                ["Laptop", "Mobile", "Headphones", "Keyboard"]
            ),
            "amount": round(random.uniform(500, 50000), 2),
            "status": "PLACED",
            "event_timestamp": datetime.now(
                timezone.utc
            ).isoformat()
        }

        # Convert event into JSON bytes
        producer.produce(
            TOPIC,
            key=order["order_id"],
            value=json.dumps(order).encode("utf-8"),
            callback=delivery_report
        )

        # Process delivery callbacks
        producer.poll(0)

        print("Generated:", order)

        time.sleep(2)

except KeyboardInterrupt:
    print("\nStopping producer...")

finally:
    producer.flush()
    print("Producer stopped.")
