import pandas as pd
import os 

def read_csv_source(path: str) -> pd.DataFrame:
    if not os.path.isfile(path):
        raise FileNotFoundError(f"CSV Source File Not Found: {path}")
    
    if not path.lower().endswith('.csv'):
        raise ValueError(f"Expected .csv File, got : {path}")
    
    try:
        df = pd.read_csv(path, encoding="utf-8", low_memory=False)
        print(f"Successfully Read {len(df)} Rows From {path}")
        return df
    except Exception as e:
        raise RuntimeError(f"Failed To Read CSV From {path}: {str(e)} ") from e