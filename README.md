# Lab 07: Building Data Pipelines with Apache Airflow

**Duration:** 60 minutes  
**Format:** Hands-on Lab  
**Tools:** Apache Airflow (local standalone or cloud)

---

## Overview

In this lab, you will build and run a complete data pipeline using Apache Airflow. You'll create DAGs, define task dependencies, configure retry behavior, observe execution in the Airflow UI, and practice backfilling historical data.

This lab demonstrates the **production workflow**: writing DAGs locally, testing them, and understanding how they would be deployed to cloud-managed Airflow services.

---

## Learning Objectives

By the end of this lab, you will be able to:

1. Set up a local Airflow environment
2. Write and deploy DAGs with multiple tasks
3. Define task dependencies using Airflow syntax
4. Configure retry behavior and failure handling
5. Observe DAG execution in the Airflow UI
6. Trigger manual DAG runs
7. Perform backfills for historical data reprocessing

---

## Scenario

You are a data engineer at **RetailPulse**, building an automated data pipeline that:

1. **Extracts** sales data from a source system
2. **Validates** data quality
3. **Transforms** data for analytics
4. **Loads** data to the data warehouse
5. **Notifies** the team upon completion

The pipeline must:
- Run daily at 6 AM UTC
- Retry failed tasks automatically
- Support reprocessing historical data
- Provide visibility into execution status

---

## Part 0: Environment Setup

Choose your environment: **Local Airflow (recommended for learning)** or **Cloud Airflow**.

---

### Option A: Local Airflow Setup (Recommended)

#### Step 1: Create Project Directory

```bash
mkdir -p ~/airflow-lab/dags
cd ~/airflow-lab
```

#### Step 2: Install Airflow

```bash
# Set Airflow home
export AIRFLOW_HOME=~/airflow-lab

# Install Airflow (standalone mode for learning)
pip install "apache-airflow==2.7.3" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.7.3/constraints-3.9.txt"
```

#### Step 3: Initialize Airflow Database

```bash
airflow db init
```

#### Step 4: Create Admin User

```bash
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin
```

#### Step 5: Start Airflow (Standalone Mode)

```bash
# This starts both webserver and scheduler in one command
airflow standalone
```

#### Step 6: Access Airflow UI

Open your browser to: **http://localhost:8080**

Login with:
- Username: `admin`
- Password: `admin`

---

### Option B: Cloud Airflow (AWS MWAA)

If you have access to AWS Managed Workflows for Apache Airflow:

#### Step 1: Create S3 Bucket for DAGs

```bash
aws s3 mb s3://retailpulse-airflow-<your-initials>
aws s3 mb s3://retailpulse-airflow-<your-initials>/dags
```

#### Step 2: Create MWAA Environment

Use the AWS Console to create an MWAA environment, pointing to your S3 bucket.

#### Step 3: Upload DAGs to S3

```bash
aws s3 cp your_dag.py s3://retailpulse-airflow-<your-initials>/dags/
```

#### Step 4: Access MWAA UI

Access the Airflow UI through the AWS Console → MWAA → Your Environment → Open Airflow UI.

---

### Option C: Cloud Airflow (Google Cloud Composer)

If you have access to Google Cloud Composer:

#### Step 1: Create Composer Environment

```bash
gcloud composer environments create retailpulse-airflow \
    --location us-central1 \
    --image-version composer-2.4.0-airflow-2.5.3
```

#### Step 2: Upload DAGs

```bash
gcloud composer environments storage dags import \
    --environment retailpulse-airflow \
    --location us-central1 \
    --source your_dag.py
```

---

## Part 1: Your First DAG (15 minutes)

### Why `.py` Files?

Airflow DAGs **must be Python files** (`.py`), not notebooks. The Airflow scheduler scans the `dags/` folder, imports each `.py` file, and registers any DAG objects it finds. This is how Airflow works in production.
```
~/airflow-lab/dags/
├── hello_airflow.py     ✅ Airflow discovers this
├── sales_pipeline.py    ✅ Airflow discovers this
└── my_dag.ipynb         ❌ Ignored (notebooks don't work)
```

### Task 1.1: Create the DAG File

Create a file `~/airflow-lab/dags/hello_airflow.py`:

```python
"""
Lab 07: Hello Airflow DAG
A simple DAG to verify Airflow is working.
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
    print("Hello from Airflow!")
    return "Hello executed successfully"

def print_date(**context):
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
```

### Task 1.2: Verify DAG Appears in UI

1. Wait 30 seconds for Airflow to detect the new DAG
2. Refresh the Airflow UI (http://localhost:8080)
3. Look for `hello_airflow` in the DAG list
4. Click on the DAG name to view its structure

### Task 1.3: Trigger a Manual Run

1. Toggle the DAG to "On" (unpause it)
2. Click the "Play" button → "Trigger DAG"
3. Watch the tasks execute in the Grid or Graph view
4. Click on a task → "Log" to see the output

**Checkpoint:** All three tasks should show green (success).

---

## Part 2: Building the Sales Pipeline DAG (20 minutes)

### Task 2.1: Create the Sales Pipeline DAG

Create a file `~/airflow-lab/dags/sales_pipeline.py`:

```python
"""
Lab 07: Sales Pipeline DAG
A realistic ETL pipeline for processing sales data.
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
    """Simulate extracting sales data from source system."""
    logical_date = context['logical_date']
    
    # Simulate extraction
    records = random.randint(900, 1100)
    print(f"Extracted {records} sales records for {logical_date.date()}")
    
    # Simulate occasional failure (10% chance)
    if random.random() < 0.1:
        raise Exception("Source system temporarily unavailable")
    
    return {"records_extracted": records, "date": str(logical_date.date())}


def validate_data(**context):
    """Validate extracted data quality."""
    print("Validating data quality...")
    
    # Simulate validation checks
    checks = [
        ("No null values in required fields", True),
        ("All amounts are positive", True),
        ("Date range is valid", True),
    ]
    
    for check_name, passed in checks:
        status = "✓ PASSED" if passed else "✗ FAILED"
        print(f"  {status}: {check_name}")
    
    print("Data validation complete!")
    return {"validation_status": "passed", "checks_run": len(checks)}


def transform_sales(**context):
    """Transform sales data for analytics."""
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
    """Transform product dimension data."""
    print("Transforming product data...")
    print("  - Updating product hierarchy")
    print("  - Refreshing category mappings")
    print("Product transformation complete!")
    return {"status": "success"}


def load_to_warehouse(**context):
    """Load transformed data to data warehouse."""
    print("Loading data to warehouse...")
    
    # Simulate load
    tables_loaded = ["fact_sales", "dim_products", "agg_daily_sales"]
    
    for table in tables_loaded:
        print(f"  - Loaded table: {table}")
    
    print("Warehouse load complete!")
    return {"tables_loaded": tables_loaded}


def send_notification(**context):
    """Send completion notification."""
    logical_date = context['logical_date']
    
    print(f"=== PIPELINE COMPLETE ===")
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
    'email_on_failure': False,  # Set to True in production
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
) as dag:
    
    # TODO: Define tasks using PythonOperator
    # Task 1: extract_sales
    extract_sales = PythonOperator(
        task_id='extract_sales',
        python_callable=extract_sales_data,
    )
    
    # Task 2: validate_data
    validate = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )
    
    # Task 3: transform_sales
    transform_sales_task = PythonOperator(
        task_id='transform_sales',
        python_callable=transform_sales,
    )
    
    # Task 4: transform_products (can run parallel with transform_sales)
    transform_products_task = PythonOperator(
        task_id='transform_products',
        python_callable=transform_products,
    )
    
    # Task 5: load_to_warehouse
    load = PythonOperator(
        task_id='load_to_warehouse',
        python_callable=load_to_warehouse,
    )
    
    # Task 6: send_notification
    notify = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
    )
    
    # TODO: Define dependencies
    # Structure:
    #                        ┌──► transform_sales ──┐
    # extract ──► validate ──┤                      ├──► load ──► notify
    #                        └──► transform_products┘
    
    extract_sales >> validate
    validate >> [transform_sales_task, transform_products_task]
    [transform_sales_task, transform_products_task] >> load
    load >> notify
```

### Task 2.2: Observe the DAG Structure

1. Refresh the Airflow UI
2. Find `sales_pipeline` in the DAG list
3. Click on the DAG → "Graph" view
4. Verify the dependency structure matches the expected pattern

### Task 2.3: Trigger and Monitor Execution

1. Toggle the DAG to "On"
2. Trigger a manual run
3. Watch the execution in Graph view
4. Note how parallel tasks (`transform_sales` and `transform_products`) run simultaneously

---

## Part 3: Handling Failures (10 minutes)

### Task 3.1: Create a Failing DAG

Create a file `~/airflow-lab/dags/failure_demo.py`:

```python
"""
Lab 07: Failure Handling Demo
Demonstrates how Airflow handles task failures.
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
    print("This task always succeeds!")
    return "success"

def sometimes_fails():
    """Task that fails 70% of the time."""
    if random.random() < 0.7:
        raise Exception("Random failure occurred!")
    print("Task succeeded this time!")
    return "success"

def depends_on_failure():
    print("This task depends on the failing task")
    return "success"

with DAG(
    dag_id='failure_demo',
    default_args=default_args,
    description='Demonstrates failure handling',
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Manual trigger only
    catchup=False,
    tags=['lab', 'demo'],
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
    
    task_a >> task_b >> task_c
```

### Task 3.2: Observe Retry Behavior

1. Trigger the `failure_demo` DAG
2. Watch as `sometimes_fails` fails and retries
3. Check the task log to see retry attempts
4. Note how `depends_on_failure` remains in "waiting" state

### Task 3.3: Manually Clear and Retry

1. If `sometimes_fails` exhausts retries and fails:
   - Click on the failed task
   - Select "Clear" to reset its state
   - Watch it retry automatically

---

## Part 4: Backfilling Historical Data (10 minutes)

### Task 4.1: Understand Backfills

A backfill runs a DAG for past dates. This is useful for:
- Reprocessing data after a bug fix
- Processing late-arriving data
- Initializing a new pipeline with historical data

### Task 4.2: Perform a Backfill via CLI

```bash
# Backfill the sales_pipeline for the past 3 days
airflow dags backfill \
    --start-date 2025-01-25 \
    --end-date 2025-01-27 \
    sales_pipeline
```

### Task 4.3: Perform a Backfill via UI

1. Go to `sales_pipeline` DAG
2. Click on the calendar icon (DAG Runs)
3. Click "+" to add a new DAG run
4. Set the logical date to a past date
5. Trigger the run

### Task 4.4: Observe Backfill Runs

1. Check the DAG Runs list
2. Note that each backfill run has a different logical date
3. This is how Airflow supports idempotent reprocessing

---

## Part 5: Cleanup and Wrap-Up (5 minutes)

### Task 5.1: Stop Airflow

```bash
# If running standalone, press Ctrl+C in the terminal
# Or kill the processes:
pkill -f airflow
```

### Task 5.2: Review What You Built

You created three DAGs:
1. `hello_airflow` — Basic DAG structure
2. `sales_pipeline` — Realistic ETL with parallel tasks
3. `failure_demo` — Failure handling and retries

---

## Stretch Goals (Optional)

### Stretch 1: Add Email Notifications

Configure email alerts on task failure:

```python
default_args = {
    'email': ['your-email@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
}
```

### Stretch 2: Add Task Documentation

Add documentation visible in the UI:

```python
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
```

### Stretch 3: Add a Sensor Task

Add a task that waits for a condition:

```python
from airflow.sensors.filesystem import FileSensor

wait_for_file = FileSensor(
    task_id='wait_for_data_file',
    filepath='/data/incoming/sales_{{ ds }}.csv',
    poke_interval=60,  # Check every 60 seconds
    timeout=3600,  # Timeout after 1 hour
)
```

---

## Submission Checklist

Before completing the lab, verify:

- [ ] Airflow environment is running
- [ ] `hello_airflow` DAG runs successfully
- [ ] `sales_pipeline` DAG runs with parallel tasks
- [ ] Observed retry behavior in `failure_demo`
- [ ] Performed at least one backfill
- [ ] Can view task logs in the Airflow UI

---

## Key Concepts Applied

| Concept | Where Applied |
|---------|---------------|
| DAG structure | All three DAGs |
| Task dependencies | `>>` syntax, parallel tasks |
| Retry configuration | `default_args`, per-task config |
| Failure propagation | `failure_demo` DAG |
| Backfills | CLI and UI backfill exercises |
| Scheduling | Cron expressions, `@daily` |
| Manual triggers | UI trigger button |
