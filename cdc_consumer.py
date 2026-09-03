from kafka import KafkaConsumer
import json

# Initialize Kafka Consumer with explicit api_version
consumer = KafkaConsumer(
    'user-events',
    bootstrap_servers=['localhost:9092'],
    api_version=(7, 4, 0),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='user-events-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Listening for incoming CDC events from Kafka...")

for message in consumer:
    event = message.value
    print(f"Received Event -> ID: {event['id']}, Name: {event['name']}, Email: {event['email']}")