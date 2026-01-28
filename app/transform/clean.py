import pandas as pd

def clean_events(df: pd.DataFrame) -> pd.DataFrame:

    print(f"Starting Cleaning On {len(df)} Raw Rows...")

    df =  df.drop_duplicates()

    df['country'] = df['country'].astype("string")
    df['event_type'] = df['event_type'].astype("string")
    df['source'] = df['source'].astype("string")


    df['amount'] = df['amount'].str.replace(r"[A-za-z$]", "",regex=True).astype("float", errors="ignore")
    df['amount'] = pd.to_numeric(df['amount'], errors='coerce')

    df['session_duration'] = df['session_duration'].astype("string").str.replace(r"[A-Za-z]", "", regex=True)
    df['session_duration'] = pd.to_numeric(df['session_duration'], errors='coerce')
    

    df["timestamp"] = pd.to_datetime(df["timestamp"], format="%m-%d-%Y %H:%M:%S", errors="coerce")

    df['status'] = df['status'].fillna("NULL")

    initial = len(df)
    df = df.dropna(subset=['event_id', 'user_id'])
    dropped = initial - len(df)
    if dropped > 0:
        print(f" Dropped {dropped} Rows With Invalid Event_Id Or User_Id")
    
    df = df.sort_values(['event_id', 'timestamp']).reset_index(drop=True)

    print(f"Cleaning Complete: {len(df)} Clean Rows Ready For Silver")

    return df 
