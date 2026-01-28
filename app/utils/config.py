import os
import yaml
from dotenv import load_dotenv

load_dotenv()

def load_config():
    config_path = "config/pipeline.yaml"

    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Config file not found at: {config_path}")

    with open(config_path, "r", encoding="utf-8") as f:
        raw_content = f.read()

    for key, value in os.environ.items():
        placeholder = f"${{{key}}}"
        raw_content = raw_content.replace(placeholder, value)
    
    try:
        config_dict = yaml.safe_load(raw_content)
        return config_dict
    except yaml.YAMLError as e:
        raise ValueError(f"YAML Parsing Error : {e}")
    except Exception as e:
        raise RuntimeError(f"Failed To Load Config : {e}")