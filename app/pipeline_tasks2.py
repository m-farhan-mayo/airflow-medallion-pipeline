import os
import json
import subprocess
import pandas as pd
from app.utils.config import load_config
from app.sources.csv_source import read_csv_source
from app.transform.clean import clean_events

def ingest_bronze():

    cfg = load_config()

    source_path = cfg["sources"]["csv"]["path"]
    bronze_path = cfg["storage"]["bronze"]

    print(f"Starting bronze ingestion...")
    print(f"  Source: {source_path}")
    print(f"  Target: {bronze_path}")

    df = read_csv_source(source_path)

    os.makedirs(os.path.dirname(bronze_path), exist_ok=True)

    df.to_json(bronze_path, orient='records', lines=True, force_ascii=False)


    print(f"Bronze Layer Written Successfully: {len(df)} Rows {bronze_path}")

def transform_silver():

    cfg = load_config()

    bronze_path = cfg['storage']['bronze']
    silver_path = cfg['storage']['silver']

    print(f"Starting silver transformation...")
    print(f"  Source: {bronze_path}")
    print(f"  Target: {silver_path}")
    
    # Read Bronze (JSON lines)
    try:
        df = pd.read_json(bronze_path, lines=True)
        print(f"Read {len(df)} Rows From Bronze")
    except Exception as e:
        raise RuntimeError(f"Failed To Read Bronze File {bronze_path} : {e}")

    silver_df = clean_events(df)


    os.makedirs(os.path.dirname(silver_path), exist_ok=True)


    silver_df.to_csv(silver_path, index=False)

    print(f"Silver Layer Written Sccessfully : {len(silver_df)} Rows -> {silver_path}")

def build_gold():

    cfg = load_config()
    dbt_dir = cfg.get('dbt', {}).get('project_dir', 'dbt')

    dbt_full_path = os.path.abspath(dbt_dir)

    print(f"Starting dbt Gold build...")
    print(f"  dbt project directory: {dbt_full_path}")

    try:
        # Run DBT Commands
        result = subprocess.run(
            ["dbt", "run"],
            cwd=dbt_full_path,
            capture_output=True,
            text=True,
            check=True
        )
        print("dbt run completed successfully")
        print(result.stdout)
    except subprocess.CalledProcessError as e:
        print("dbt failed!")
        print(e.stdout)
        print(e.stderr)
        raise RuntimeError(f"dbt run failed with exit code {e.returncode}")
    except FileNotFoundError:
        raise RuntimeError("dbt CLI not found. Make sure dbt is installed and in PATH.")