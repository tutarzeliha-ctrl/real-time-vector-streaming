import json
import time
from kafka import KafkaProducer

# Initialize Kafka producer and define JSON serializer
producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("🚀 Real-time Vector Streaming Producer Started...")

# Define sample streaming events
stream_events = [
    {"event_id": "EVT-9001", "action": "product_updated", "text": "Real-time vector streaming pipeline connected for live RAG updates."},
    {"event_id": "EVT-9002", "action": "schema_changed", "text": "Table dim_orders schema updated: added payment_status (VARCHAR)."}
]

# Send events to the Kafka topic sequentially
for event in stream_events:
    producer.send('vector-stream-topic', value=event)
    print(f"Sent to Kafka: {event['event_id']}")
    time.sleep(2)

producer.flush()