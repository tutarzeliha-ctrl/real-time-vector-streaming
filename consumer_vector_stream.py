from kafka import KafkaConsumer
import json
import chromadb

# Initialize ChromaDB persistent client
chroma_client = chromadb.PersistentClient(path="./chroma_db")
collection = chroma_client.get_or_create_collection(name="user_vector_collection")

# Initialize Kafka Consumer for CDC events
consumer = KafkaConsumer(
    'user-events',
    bootstrap_servers=['localhost:9092'],
    api_version=(7, 4, 0),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='vector-consumer-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Consuming CDC events and storing vectors into ChromaDB...")

for message in consumer:
    event = message.value
    user_id = str(event['id'])
    user_name = event['name']
    user_email = event['email']
    
    # Create document text for vector embedding storage
    document_text = f"User name: {user_name}, Email: {user_email}"
    
    # Upsert data into ChromaDB collection
    collection.upsert(
        documents=[document_text],
        metadatas=[{"email": user_email, "name": user_name}],
        ids=[user_id]
    )
    print(f"Vector Stored -> ID: {user_id}, Name: {user_name}")