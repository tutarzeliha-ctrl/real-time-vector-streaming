import json
import requests
from kafka import KafkaConsumer
from sentence_transformers import SentenceTransformer
import chromadb
import snowflake.connector

# Initialize Kafka Consumer
consumer = KafkaConsumer(
    'vector-stream-topic',
    bootstrap_servers=['127.0.0.1:9092'],
    auto_offset_reset='latest',
    enable_auto_commit=True,
    group_id='vector-consumer-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# Load lightweight embedding model (384 dimensions)
model = SentenceTransformer('all-MiniLM-L6-v2')

# Initialize ChromaDB Local Persistent Client
chroma_client = chromadb.PersistentClient(path="./chroma_db")
collection = chroma_client.get_or_create_collection(name="realtime_vectors")

# Slack Webhook Configuration for Alerts
SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/SENIN/WEBHOOK/URLIN"

def send_slack_alert(message):
    """Send real-time alert notifications to Slack channel."""
    payload = {"text": f"🚨 *Real-time Vector Alert:* {message}"}
    response = requests.post(SLACK_WEBHOOK_URL, json=payload)
    if response.status_code != 200:
        print(f"Failed to send Slack alert: {response.text}")

# Snowflake Connection Configuration
def get_snowflake_connection():
    """Establish and return a connection to Snowflake data warehouse."""
    return snowflake.connector.connect(
        user='SENIN_USER',
        password='SENIN_PASSWORD',
        account='SENIN_ACCOUNT',
        warehouse='COMPUTE_WH',
        database='VECTOR_DB',
        schema='PUBLIC'
    )

print("🎧 Listening to Kafka stream & Upserting Vectors to ChromaDB...")

# Start consuming real-time events from Kafka
for message in consumer:
    event = message.value
    event_id = event.get("event_id", "UNKNOWN")
    text = event.get("text", "")
    action = event.get("action", "normal")
    
    # Generate 384-dim vector embedding from the event text
    vector = model.encode(text).tolist()
    
    # Upsert vector and metadata into ChromaDB
    collection.upsert(
        ids=[event_id],
        embeddings=[vector],
        documents=[text],
        metadatas=[{"action": action}]
    )
    
    print(f"\n📥 Received Event: {event_id}")
    print(f"🧬 Generated Vector Embedding (Dim: {len(vector)})")
    print(f"✅ Successfully upserted to ChromaDB in real-time!")
    
    # Trigger Slack alert if a critical event or schema change occurs
    if action == "schema_changed":
        send_slack_alert(f"Schema change detected for event ID: {event_id}!")