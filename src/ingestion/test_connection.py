
import os
from dotenv import load_dotenv
from confluent_kafka.admin import AdminClient

# Load credentials from the .env file
load_dotenv()

# Redpanda connection configuration
config = {
    "bootstrap.servers": os.getenv("REDPANDA_BOOTSTRAP"),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-256",
    "sasl.username": os.getenv("REDPANDA_USERNAME"),
    "sasl.password": os.getenv("REDPANDA_PASSWORD"),
}

# Check whether credentials are available
if not all([
    config["bootstrap.servers"],
    config["sasl.username"],
    config["sasl.password"]
]):
    raise ValueError("Missing Redpanda credentials in .env")

# Create an admin client
admin = AdminClient(config)

# Test connection and retrieve topic metadata
try:
    metadata = admin.list_topics(timeout=15)

    print("Connected to Redpanda successfully!")
    print("Available topics:")

    for topic in metadata.topics:
        print(f"- {topic}")

except Exception as e:
    print("Connection failed:", e)
