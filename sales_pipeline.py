"""
Lab 07: Sales Pipeline DAG (SOLUTION)
A realistic ETL pipeline for processing sales data.

This demonstrates:
- Multiple tasks with dependencies
- Parallel task execution
- Retry configuration
- Task documentation
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import random


# =============================================================================
# TASK FUNCTIONS
# =============================================================================

def extract_sales_data(**context):
    """
    Simulate extracting sales data from source system.
    
    In production, this would:
    - Connect to a database or API
    - Query for records within the date range
    - Handle pagination and rate limits
    """
    logical_date = context['logical_date']
    
    # Simulate extraction
    records = random.randint(900, 1100)
    print(f"Extracted {records} sales records for {logical_date.date()}")
    
    # Simulate occasional failure (10% chance)
    # Remove this in production or adjust for testing
    if random.random() < 0.1:
        raise Exception("Source system temporarily unavailable")
    
    return {"records_extracted": records, "date": str(logical_date.date())}


def validate_data(**context):
    """
    Validate extracted data quality.
    
    In production, this would:
    - Check for null values
    - Validate data types
    - Verify referential integrity
    - Check for duplicates
    """
    print("Validating data quality...")
    
    # Simulate validation checks
    checks = [
        ("No null values in required fields", True),
        ("All amounts are positive", True),
        ("Date range is valid", True),
        ("No duplicate transaction IDs", True),
    ]
    
    for check_name, passed in checks:
        status = "✓ PASSED" if passed else "✗ FAILED"
        print(f"  {status}: {check_name}")
    
    print("Data validation complete!")
    return {"validation_status": "passed", "checks_run": len(checks)}


def transform_sales(**context):
    """
    Transform sales data for analytics.
    
    In production, this would:
    - Apply business logic
    - Calculate derived metrics
    - Standardize formats
    """
    print("Transforming sales data...")
    
    # Simulate transformations
    transformations = [
        "Standardizing currency to USD",
        "Calculating daily totals",
        "Adding product categories",
        "Computing rolling averages",
    ]
    
    for t in transformations:
        print(f"  - {t}")
    
    print("Transformation complete!")
    return {"transformations_applied": len(transformations)}


def transform_products(**context):
    """
    Transform product dimension data.
    
    This runs in PARALLEL with transform_sales.
    """
    print("Transforming product data...")
    print("  - Updating product hierarchy")
    print("  - Refreshing category mappings")
    print("  - Calculating product metrics")
    print("Product transformation complete!")
    return {"status": "success"}


def load_to_warehouse(**context):
    """
    Load transformed data to data warehouse.
    
    In production, this would:
    - Connect to the warehouse
    - Perform upsert operations
    - Update table partitions
    """
    print("Loading data to warehouse...")
    
    # Simulate load
    tables_loaded = ["fact_sales", "dim_products", "agg_daily_sales"]
    
    for table in tables_loaded:
        print(f"  - Loaded table: {table}")
    
    print("Warehouse load complete!")
    return {"tables_loaded": tables_loaded}


def send_notification(**context):
    """
    Send completion notification.
    
    In production, this would:
    - Send email to stakeholders
    - Post to Slack channel
    - Update monitoring dashboard
    """
    logical_date = context['logical_date']
    
    print("=" * 40)
    print("PIPELINE COMPLETE")
    print("=" * 40)
    print(f"Date: {logical_date.date()}")
    print(f"Status: SUCCESS")
    print(f"Notification sent to: data-team@retailpulse.com")
    
    return {"notification_sent": True}


# =============================================================================
# DAG DEFINITION
# =============================================================================

default_args = {
    'owner': 'data_team',
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
    'email_on_failure': False,  # Set to True in production with SMTP configured
}

with DAG(
    dag_id='sales_pipeline',
    default_args=default_args,
    description='Daily sales data pipeline',
    start_date=datetime(2025, 1, 1),
    schedule='0 6 * * *',  # Daily at 6 AM UTC
    catchup=False,
    tags=['sales', 'etl', 'production'],
    max_active_runs=1,  # Only one run at a time
    doc_md="""
    ## Sales Pipeline DAG
    
    This DAG processes daily sales data through an ETL pipeline.
    
    ### Pipeline Structure
    ```
                         ┌──► transform_sales ──┐
    extract ──► validate ┤                      ├──► load ──► notify
                         └──► transform_products┘
    ```
    
    ### Schedule
    Runs daily at 6 AM UTC
    
    ### Owner
    Data Engineering Team
    """,
) as dag:
    
    # Extract task
    extract_sales = PythonOperator(
        task_id='extract_sales',
        python_callable=extract_sales_data,
        doc_md="""
        ## Extract Sales Data
        
        Extracts sales records from the source system.
        
        **Source:** RetailPulse Sales API  
        **Frequency:** Daily  
        **Expected Records:** 900-1100
        """,
    )
    
    # Validate task
    validate = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )
    
    # Transform tasks (can run in parallel)
    transform_sales_task = PythonOperator(
        task_id='transform_sales',
        python_callable=transform_sales,
    )
    
    transform_products_task = PythonOperator(
        task_id='transform_products',
        python_callable=transform_products,
    )
    
    # Load task
    load = PythonOperator(
        task_id='load_to_warehouse',
        python_callable=load_to_warehouse,
    )
    
    # Notification task
    notify = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
    )
    
    # Define dependencies
    #                        ┌──► transform_sales ──┐
    # extract ──► validate ──┤                      ├──► load ──► notify
    #                        └──► transform_products┘
    
    extract_sales >> validate
    validate >> [transform_sales_task, transform_products_task]
    [transform_sales_task, transform_products_task] >> load
    load >> notify
