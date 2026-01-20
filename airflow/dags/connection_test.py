from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.trino.hooks.trino import TrinoHook
from datetime import datetime

def test_connection():
    print("Attempting to connect to Trino...")
    trino = TrinoHook(trino_conn_id='trino_default')
    
    # 1. Simple query to check connection
    print("Running 'SELECT 1' check...")
    result = trino.get_first("SELECT 1")
    print(f"Connection Check Result: {result}")
    
    # 2. Try an INSERT
    print("Attempting INSERT...")
    trino.run("""
        INSERT INTO icehouse.bronze.github_events VALUES (
            'TEST-999',
            'ConnectionTest',
            ROW(0, 'Test', 'url'),
            ROW(0, 'Test', 'url'),
            ROW(0, 0, 0, 'ref', 'head', 'before', ARRAY[]),
            true,
            TIMESTAMP '2026-01-20 00:00:00'
        )
    """)
    print("INSERT command finished without error.")

with DAG(
    '0_connection_debug',
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:
    
    t1 = PythonOperator(
        task_id='debug_trino',
        python_callable=test_connection
    )