from app.pipeline_tasks import build_gold

if __name__ == "__main__":

    try:
        build_gold()
    except Exception as e:
        print(f"Error During Gold Build : {e}")