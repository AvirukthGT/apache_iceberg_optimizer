import json
import gzip
import os
from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.trino.hooks.trino import TrinoHook

# CONFIGURATION
LOCAL_FILE_PATH = "/opt/airflow/temp_data.json.gz"

default_args = {
    'owner': 'data_engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def download_file(**context):
    # Downloading 1 hour of data
    # Using a fixed date for testing to ensure data exists (Jan 1, 2024, 3 PM)
    url = "https://data.gharchive.org/2024-01-01-15.json.gz"
    
    print(f"Downloading {url}...")
    response = requests.get(url, stream=True)
    
    with open(LOCAL_FILE_PATH, 'wb') as f:
        f.write(response.content)
    print("Download complete.")

def process_and_load():
    # 2. Connect to Trino
    trino_hook = TrinoHook(trino_conn_id='trino_default')
    
    insert_query = """
    INSERT INTO icehouse.bronze.github_events VALUES 
    """
    
    values_list = []
    
    #  UPDATED SETTINGS FOR STABILITY 
    batch_size = 20       # Small batch to commit frequently
    max_rows = 100        # Stop after 100 rows (enough for demo)
    total_inserted = 0
  

    print(f"Starting ingestion. Batch size: {batch_size}, Max rows: {max_rows}")

    # Reading compressed file
    with gzip.open(LOCAL_FILE_PATH, 'rt', encoding='utf-8') as f:
        for line in f:
            try:
                event = json.loads(line)
                
                Filter for PushEvents only
                if event['type'] != 'PushEvent':
                    continue

                Parse Nested Structures (Safe parsing with defaults)
                actor = event.get('actor', {})
                repo = event.get('repo', {})
                payload = event.get('payload', {})
                
                # Cleaning strings to prevent SQL injection issues with quotes
                actor_login = str(actor.get('login', '')).replace("'", "")
                repo_name = str(repo.get('name', '')).replace("'", "")
                ref = str(payload.get('ref', '')).replace("'", "")

                # Constructing SQL Row
                row = f"""(
                    '{event.get('id')}',
                    '{event.get('type')}',
                    ROW({actor.get('id', 0)}, '{actor_login}', '{actor.get('avatar_url', '')}'),
                    ROW({repo.get('id', 0)}, '{repo_name}', '{repo.get('url', '')}'),
                    ROW(
                        {payload.get('push_id', 0)}, 
                        {payload.get('size', 0)}, 
                        {payload.get('distinct_size', 0)}, 
                        '{ref}', 
                        '{payload.get('head', '')}', 
                        '{payload.get('before', '')}', 
                        ARRAY[] -- Skipping commits array for stability
                    ),
                    {str(event.get('public', 'false')).lower()},
                    TIMESTAMP '{event.get('created_at').replace('T', ' ').replace('Z', '')}'
                )"""
                values_list.append(row)

                # Batch Insert (The "Micro-Batch" Fix)
                if len(values_list) >= batch_size:
                    print(f"Committing batch of {len(values_list)} records...")
                    full_sql = insert_query + ",".join(values_list)
                    trino_hook.run(full_sql)
                    
                    # Updating counters
                    total_inserted += len(values_list)
                    values_list = [] # Clear the list for the next batch
                    print(f"Batch Success! Total rows loaded: {total_inserted}")
                    
                    # Check Limit
                    if total_inserted >= max_rows:
                        print(f"Hit limit of {max_rows} rows. Stopping ingestion.")
                        break
            
            except Exception as e:
                print(f"Skipping bad row: {e}")
                continue

    # Insert any remaining rows (if we didn't hit the limit)
    if values_list:
        print(f"Inserting final batch of {len(values_list)} records...")
        full_sql = insert_query + ",".join(values_list)
        trino_hook.run(full_sql)
        total_inserted += len(values_list)

    print(f"Job finished. Successfully loaded {total_inserted} events into Iceberg!")

with DAG(
    '1_ingest_github_data_python',
    default_args=default_args,
    schedule_interval=None, # Manual trigger only
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['ingestion', 'iceberg']
) as dag:

    t1 = PythonOperator(
        task_id='download_file',
        python_callable=download_file,
        provide_context=True
    )

    t2 = PythonOperator(
        task_id='load_to_trino',
        python_callable=process_and_load
    )

    t1 >> t2