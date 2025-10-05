from datetime import datetime, timedelta

# Airflow imports (commented for local execution, uncomment for real Airflow)
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.operators.dummy import DummyOperator
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False
    print("Airflow not installed. Running in simulation mode.")

from data_migration_flow import (
    create_tables,
    load_data,
    transform_records,
    validate_balances,
    generate_report
)

# DAG Configuration
DEFAULT_ARGS = {
    'owner': 'data_engineer',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

DAG_ID = 'financial_data_migration'
DESCRIPTION = 'ETL pipeline for financial data migration with double-entry validation'

# ========================================
# AIRFLOW DAG DEFINITION (Real Airflow)
# ========================================

if AIRFLOW_AVAILABLE:
    with DAG(
        dag_id=DAG_ID,
        default_args=DEFAULT_ARGS,
        description=DESCRIPTION,
        schedule_interval=None,  # Run once (manual trigger)
        catchup=False,
        tags=['finance', 'migration', 'etl']
    ) as dag:
        
        # Start task
        start = DummyOperator(task_id='start')
        
        # Setup tasks
        task_create_tables = PythonOperator(
            task_id='create_tables',
            python_callable=create_tables
        )
        
        task_load_data = PythonOperator(
            task_id='load_data',
            python_callable=load_data
        )
        
        # Transformation task
        task_transform = PythonOperator(
            task_id='transform_records',
            python_callable=transform_records
        )
        
        # Validation task
        task_validate = PythonOperator(
            task_id='validate_balances',
            python_callable=validate_balances
        )
        
        # Report generation task
        task_report = PythonOperator(
            task_id='generate_report',
            python_callable=generate_report
        )
        
        # End task
        end = DummyOperator(task_id='end')
        
        # Define task dependencies (flow)
        start >> task_create_tables >> task_load_data >> task_transform >> task_validate >> task_report >> end


# ========================================
# LOCAL SIMULATION (Without Airflow)
# ========================================

def run_local_simulation():
    """Simulates DAG execution locally without Airflow."""
    print("="*50)
    print(f"DAG: {DAG_ID}")
    print(f"Description: {DESCRIPTION}")
    print("="*50)
    
    # Execute initial tasks
    initial_tasks = [
        ('start', lambda: print("Starting pipeline...")),
        ('create_tables', create_tables),
        ('load_data', load_data),
        ('transform_records', transform_records),
    ]
    
    for task_id, task_callable in initial_tasks:
        print(f"\n[RUNNING] Task: {task_id}")
        try:
            task_callable()
            print(f"[SUCCESS] Task: {task_id}")
        except Exception as e:
            print(f"[FAILED] Task: {task_id} - Error: {e}")
            raise
    
    # Execute validate_balances and store results
    print(f"\n[RUNNING] Task: validate_balances")
    try:
        non_quadrant_count, invalid_trx_results = validate_balances()
        print(f"[SUCCESS] Task: validate_balances")
    except Exception as e:
        print(f"[FAILED] Task: validate_balances - Error: {e}")
        raise
    
    # Execute generate_report with results from validate_balances
    print(f"\n[RUNNING] Task: generate_report")
    try:
        generate_report(
            local_non_quadrant_count=non_quadrant_count,
            local_invalid_trx_results=invalid_trx_results
        )
        print(f"[SUCCESS] Task: generate_report")
    except Exception as e:
        print(f"[FAILED] Task: generate_report - Error: {e}")
        raise
    
    # End task
    print(f"\n[RUNNING] Task: end")
    print("Pipeline completed!")
    print(f"[SUCCESS] Task: end")


if __name__ == '__main__':
    if not AIRFLOW_AVAILABLE:
        run_local_simulation()
    else:
        print("Airflow is available. Deploy this file to your Airflow DAGs folder.")