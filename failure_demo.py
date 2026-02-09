"""
Lab 07: Failure Handling Demo
Demonstrates how Airflow handles task failures and retries.

This DAG intentionally includes a task that fails randomly
to demonstrate:
- Automatic retry behavior
- Downstream task blocking
- Manual task clearing and rerun
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import random


default_args = {
    'owner': 'data_team',
    'retries': 3,
    'retry_delay': timedelta(seconds=10),
}


def always_succeeds():
    """A task that always succeeds."""
    print("=" * 40)
    print("This task always succeeds!")
    print("=" * 40)
    return "success"


def sometimes_fails():
    """
    A task that fails 70% of the time.
    
    This demonstrates:
    - Automatic retries
    - Exponential backoff (if configured)
    - Task state transitions
    """
    roll = random.random()
    print(f"Random roll: {roll:.2f}")
    
    if roll < 0.7:
        print("💥 FAILURE! Task is failing...")
        raise Exception("Random failure occurred! (This is intentional for demo)")
    
    print("✓ SUCCESS! Task succeeded this time!")
    return "success"


def depends_on_failure():
    """
    A task that depends on the failing task.
    
    This will show 'upstream_failed' status when sometimes_fails fails.
    """
    print("=" * 40)
    print("This task depends on the failing task")
    print("If you see this, the upstream task succeeded!")
    print("=" * 40)
    return "success"


with DAG(
    dag_id='failure_demo',
    default_args=default_args,
    description='Demonstrates failure handling and retries',
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Manual trigger only
    catchup=False,
    tags=['lab', 'demo', 'failure'],
    doc_md="""
    ## Failure Handling Demo
    
    This DAG demonstrates Airflow's failure handling capabilities.
    
    ### Tasks
    1. `always_succeeds` - Always completes successfully
    2. `sometimes_fails` - Fails 70% of the time (intentionally)
    3. `depends_on_failure` - Shows upstream_failed when blocked
    
    ### What to Observe
    - Watch the retry counter on `sometimes_fails`
    - Note how `depends_on_failure` waits (doesn't fail itself)
    - Try clearing a failed task to rerun it
    
    ### Configuration
    - Retries: 3
    - Retry delay: 10 seconds
    """,
) as dag:
    
    task_a = PythonOperator(
        task_id='always_succeeds',
        python_callable=always_succeeds,
    )
    
    task_b = PythonOperator(
        task_id='sometimes_fails',
        python_callable=sometimes_fails,
    )
    
    task_c = PythonOperator(
        task_id='depends_on_failure',
        python_callable=depends_on_failure,
    )
    
    # Linear dependencies: A -> B -> C
    task_a >> task_b >> task_c
