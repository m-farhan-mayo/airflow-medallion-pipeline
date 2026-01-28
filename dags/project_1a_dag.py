from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

from app.pipeline_tasks import(
    ingest_bronze,
    transform_silver,
    build_gold
)

default_args = {
    'owner' : 'Farhan',
    'depends_on_past' : False,
    'retries' : 1,
    'retry_delay' : timedelta(seconds=300),
}

with DAG(
    dag_id = 'project_1a_file_batch',
    default_args = default_args,
    description = 'Project 1A - File Batch Pipeline: Bronze -> Silver -> Gold (DBT)',
    schedule_interval = None,
    start_date = datetime(2025, 1, 1),
    catchup=False,
    tags = ['project-1a', 'batch', 'medallion'],
) as dag:

    t1 = PythonOperator(
        task_id = 'ingest_bronze',
        python_callable = ingest_bronze
    )

    t2 = PythonOperator(
        task_id = 'transform_silver',
        python_callable = transform_silver
    )

    t3 = PythonOperator(
        task_id = 'build_gold',
        python_callable = build_gold
    )

    # Dependencies
    t1 >> t2 >> t3