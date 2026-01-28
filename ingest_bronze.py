from app.pipeline_tasks import ingest_bronze

if __name__ == "__main__":
    try:
        ingest_bronze()
    except Exception as e:
        print(f"Error During Bronze Ingestion : {e}")