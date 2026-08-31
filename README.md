# 🚀 Real-time Vector Streaming & ChromaDB Pipeline

A real-time data engineering and streaming architecture designed to ingest event streams via **Apache Kafka**, process and generate vector embeddings using **Sentence-Transformers**, persist vector spaces locally in **ChromaDB**, and monitor live data flows through an interactive **Streamlit** dashboard.

---

## 🏗️ Architecture & Workflow

1. **Event Generation (`producer.py`):** Simulates real-time application events (e.g., product updates, schema changes) and streams them to Kafka topics.
2. **Stream Processing & Embedding (`consumer_vector_stream.py`):** Consumes messages from Kafka, generates 384-dimensional vector embeddings using `all-MiniLM-L6-v2`, and upserts them directly into ChromaDB.
3. **Vector Persistence & Storage (`ChromaDB`):** Local persistent vector database storing high-dimensional embeddings and contextual metadata.
4. **Interactive Dashboard (`app.py`):** A Streamlit-powered web application providing real-time visibility into stored vector counts, collections, and recent event metadata.

---

## 🛠️ Tech Stack

* **Streaming & Orchestration:** Apache Kafka, Apache Zookeeper, ksqlDB
* **Data Processing & AI/ML:** Python, Sentence-Transformers (`all-MiniLM-L6-v2`)
* **Vector Database:** ChromaDB (Persistent Client)
* **Visualization & Monitoring:** Streamlit
* **Containerization:** Docker & Docker Compose

---

## 🚀 Quick Start & Installation

### 1. Clone the Repository
```bash
git clone [https://github.com/tutarzeliha-ctrl/real-time-vector-streaming.git](https://github.com/tutarzeliha-ctrl/real-time-vector-streaming.git)
cd real-time-vector-streaming
2. Start Infrastructure (Docker Compose)
Bash
docker-compose up -d
3. Set Up Virtual Environment & Dependencies
Bash
python -m venv venv
# On Windows (PowerShell):
.\venv\Scripts\Activate.ps1
# Install requirements
pip install kafka-python sentence-transformers chromadb streamlit requests snowflake-connector-python
4. Run the Pipeline
Start the Consumer (Terminal 1):

Bash
python consumer_vector_stream.py
Start the Producer (Terminal 2):

Bash
python producer.py
Launch the Streamlit Dashboard (Terminal 3):

Bash
streamlit run app.py
📊 Dashboard Preview
(Real-time monitoring of vector embeddings, collection metrics, and event metadata)