import streamlit as st
import chromadb

st.set_page_config(page_title="Real-time Vector Streaming Monitor", layout="wide")

st.title("🚀 Real-time Vector Streaming & ChromaDB Monitor")
st.markdown("Monitor vector embedding data streamed in real-time via Kafka and saved to ChromaDB.")

# ChromaDB connection (default local directory)
try:
    client = chromadb.PersistentClient(path="./chroma_db")
    collections = client.list_collections()
    
    if not collections:
        st.warning("No collections found in ChromaDB yet. Make sure the producer and consumer are running.")
    else:
        selected_collection_name = st.selectbox("Select Collection", [col.name for col in collections])
        collection = client.get_collection(selected_collection_name)
        
        # Total record count in the collection
        count = collection.count()
        st.metric(label="Total Vector Count", value=count)
        
        # List data records
        if count > 0:
            st.subheader("📋 Recently Stored Vector Data")
            data = collection.get(include=["documents", "metadatas", "embeddings"])
            
            for i in range(len(data["ids"])):
                with st.expander(f"Record ID: {data['ids'][i]}"):
                    st.write(f"**Document / Text:** {data['documents'][i]}")
                    st.write(f"**Metadata:** {data['metadatas'][i]}")
                    if data['embeddings'] is not None:
                        st.write(f"**Embedding Dimension:** {len(data['embeddings'][i])}")
        else:
            st.info("The collection is empty.")

except Exception as e:
    st.error(f"An error occurred while connecting to ChromaDB: {e}")