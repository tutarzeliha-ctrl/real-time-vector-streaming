from kafka import KafkaConsumer
import json

# Initialize Kafka consumer with explicit API version
consumer = KafkaConsumer(
    'user-events',
    bootstrap_servers=['localhost:9092'],
    api_version=(7, 4, 0),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='user-events-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Kafka Consumer is active, listening for messages...")

# Listen and print incoming messages
for message in consumer:
    print(f"Received -> Topic: {message.topic}, Partition: {message.partition}, Offset: {message.offset}")
    print(f"Data: {message.value}\n")