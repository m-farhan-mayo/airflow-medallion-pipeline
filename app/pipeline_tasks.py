import os
import json
import subprocess
import pandas as pd
from app.utils.config import load_config
from app.sources.csv_source import read_csv_source
from app.transform.clean import clean_events

def ingest_bronze():
    # Airflow Task 1 

    cfg = load_config()

    source_path = cfg['sources']['csv']['path']
    bronze_path = cfg['storage']['bronze']
    
    print(f"[ingest_bronze] Starting...")
    print(f"  Source CSV : {source_path}")
    print(f"  Bronze target: {bronze_path}")

    df = read_csv_source(source_path)

    os.makedirs(os.path.dirname(bronze_path), exist_ok=True)
    df.to_json(bronze_path, orient='records', lines=True, force_ascii=False)

    print(f"[Ingest_Bronze] Done - {len(df)} Rows Written")

def transform_silver():
    # Airflow Task 2

    cfg = load_config()

    bronze_path = cfg['storage']['bronze']
    silver_path = cfg['storage']['silver']
    
    print(f"[transform_silver] Starting...")
    print(f"  Bronze source : {bronze_path}")
    print(f"  Silver target : {silver_path}")

    df = pd.read_json(bronze_path, lines=True)
    print(f"Read {len(df)} Rows From Bronze")


    clean_df = clean_events(df)


    os.makedirs(os.path.dirname(silver_path), exist_ok=True)
    clean_df.to_csv(silver_path, index=False)

    print(f"[transform_silver] Done - {len(clean_df)} rows written")

def build_gold():
    # Airflow Task 3

    cfg = load_config()
    dbt_dir = os.path.abspath(cfg.get('dbt', {}).get('project_dir', 'dbt'))

    print(f"[build_gold] Starting dbt run...")
    print(f"  dbt project dir: {dbt_dir}")
    
    import shutil
    dbt_exe = shutil.which('dbt')
    if not dbt_exe:
        raise RuntimeError("dbt executable not found in PATH")
    print(f"  dbt executable: {dbt_exe}")

    try:
        # Clean first
        subprocess.run(
            [dbt_exe, 'clean', '--profiles-dir', dbt_dir],
            cwd = dbt_dir,
            check = True,
            stdout = subprocess.DEVNULL,
            stderr = subprocess.DEVNULL
        )
        
        result = subprocess.run(
            [dbt_exe, 'run', '--profiles-dir', dbt_dir],
            cwd = dbt_dir,
            capture_output=True,
            text = True,
            check = True
        )
        print("[build_gold] dbt run completed successfully")
        print(result.stdout.strip())
    except subprocess.CalledProcessError as e:
        print("[build_gold] dbt failed!")
        print("STDOUT:", e.stdout.strip())
        print("STDERR:", e.stderr.strip())
        raise
    except FileNotFoundError:
        raise RuntimeError("dbt CLI not found. Ensure dbt-core & dbt-duckdb are installed.")