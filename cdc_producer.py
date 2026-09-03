import time
import json
from kafka import KafkaProducer
import psycopg2

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    api_version=(7, 4, 0),
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# Database connection parameters
db_config = {
    "dbname": "postgres",
    "user": "postgres",
    "password": "postgres",  
    "host": "127.0.0.1",
    "port": "5432"
}

print("CDC Producer is running, tracking PostgreSQL changes...")

last_id = 0

try:
    while True:
        conn = psycopg2.connect(**db_config)
        cursor = conn.cursor()
        
        # Fetch newly added rows based on ID tracker
        cursor.execute("SELECT id, name, email, created_at FROM users WHERE id > %s ORDER BY id ASC;", (last_id,))
        new_records = cursor.fetchall()
        
        for row in new_records:
            record_id, name, email, created_at = row
            event_data = {
                "id": record_id,
                "event": "user_inserted",
                "name": name,
                "email": email,
                "created_at": str(created_at)
            }
            
            producer.send('user-events', value=event_data)
            print(f"CDC Event Sent -> ID: {record_id}, Name: {name}")
            last_id = record_id  # Update last processed ID tracker
            
        cursor.close()
        conn.close()
        
        time.sleep(2)  # Poll every 2 seconds
        
except KeyboardInterrupt:
    print("CDC Producer stopped by user.")
    producer.flush()