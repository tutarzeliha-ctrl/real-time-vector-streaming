# real-time-vector-streaming

A small local demo: user events go through Kafka into a ChromaDB collection, and a Streamlit page shows what was stored.

## What it does

1. `producer.py` sends 5 test `user_created` events to the Kafka topic `user-events`.
2. `cdc_producer.py` (optional) polls a PostgreSQL `users` table every 2 seconds and sends rows with a higher `id` than the last one it saw to the same topic.
3. `consumer_vector_stream.py` reads `user-events` and upserts each event into the ChromaDB collection `user_vector_collection`, keyed by user id. ChromaDB embeds the text with its default model, all-MiniLM-L6-v2 (384 dimensions).
4. `app.py` (Streamlit) lists the collections, the record count and each stored record with its embedding size.

`consumer.py` and `cdc_consumer.py` only print the events; they are for checking the topic.

## Run (Windows PowerShell)

```powershell
docker compose up -d                       # Zookeeper, Kafka, PostgreSQL
python -m venv venv; .\venv\Scripts\Activate.ps1
pip install kafka-python chromadb streamlit psycopg2-binary
python consumer_vector_stream.py           # terminal 1
python producer.py                         # terminal 2
streamlit run app.py                       # terminal 3
```

## Limits

- Not change data capture: `cdc_producer.py` polls by increasing `id`, so updates and deletes are not seen. A real CDC setup would use Debezium on the PostgreSQL WAL (as in [realtime-cdc-lakehouse](https://github.com/tutarzeliha-ctrl/realtime-cdc-lakehouse)).
- No tests and no similarity search yet; the page shows stored records, not query results.
- Upserts are keyed by user id, so replaying the topic does not create duplicates, but offsets are auto-committed, so a crash between a commit and its upsert can skip an event.
- Local demo only: one Kafka broker, a local ChromaDB folder, test data.
