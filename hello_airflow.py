"""
Lab 07: Hello Airflow DAG
A simple DAG to verify Airflow is working.

This is a STARTER file - students will create this from scratch
following the lab instructions.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Default arguments for all tasks
default_args = {
    'owner': 'data_team',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}


def print_hello():
    """Simple function that prints hello."""
    print("Hello from Airflow!")
    return "Hello executed successfully"


def print_date(**context):
    """Print the logical execution date."""
    execution_date = context['logical_date']
    print(f"Execution date: {execution_date}")
    return str(execution_date)


# DAG definition
with DAG(
    dag_id='hello_airflow',
    default_args=default_args,
    description='A simple hello world DAG',
    start_date=datetime(2025, 1, 1),
    schedule='@daily',
    catchup=False,
    tags=['lab', 'hello'],
) as dag:
    
    hello_task = PythonOperator(
        task_id='say_hello',
        python_callable=print_hello,
    )
    
    date_task = PythonOperator(
        task_id='print_date',
        python_callable=print_date,
    )
    
    goodbye_task = BashOperator(
        task_id='say_goodbye',
        bash_command='echo "Goodbye from Airflow!"',
    )
    
    # Dependencies: hello -> date -> goodbye
    hello_task >> date_task >> goodbye_task
