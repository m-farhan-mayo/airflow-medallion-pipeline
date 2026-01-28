from app.pipeline_tasks import transform_silver

if __name__ == "__main__":
    try:
        transform_silver()
    except Exception as e:
        print(f"Error During Silver Transformation : {e}")