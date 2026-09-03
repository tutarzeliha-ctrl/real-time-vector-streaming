from kafka import KafkaProducer
import json
import time

# Initialize Kafka producer with explicit API version
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    api_version=(7, 4, 0),
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

print("Kafka Producer is active, sending messages...")

# Send test data
for i in range(5):
    data = {
        "id": i,
        "event": "user_created",
        "name": f"User_{i}",
        "email": f"user_{i}@example.com"
    }
    producer.send('user-events', value=data)
    print(f"Sent: {data}")
    time.sleep(1)

producer.flush()
print("All messages have been successfully sent to Kafka!")