from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def test_function():
    return "Test successful!"

dag = DAG(
    'test_dag',
    description='Simple test',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False
)

task = PythonOperator(
    task_id='test_task',
    python_callable=test_function,
    dag=dag
)