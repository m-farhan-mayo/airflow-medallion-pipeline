from time import process_time
from pprint import pprint
from app.utils.config import load_config

if __name__ == "__main__":
    try:
        cfg = load_config()
        print("Config Loaded Successfully!")
        print("Full Config : ")
        import pprint
        pprint.pprint(cfg, indent=2)
    except Exception as e:
        print(f"Error Loading Config : {e}")