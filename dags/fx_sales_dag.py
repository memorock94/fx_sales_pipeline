from datetime import datetime, timedelta
from airflow import DAG                                  # Core Airflow workflow class
from airflow.operators.bash import BashOperator          # Executes Python/Spark scripts via shell commands

# Default settings applied to every task in the DAG
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,                                        # Automatically retries failed API/Spark tasks twice
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="fx_sales_daily_pipeline",                    # Unique pipeline name shown in Airflow UI
    default_args=default_args,
    description="Daily ingestion of legacy .dat sales + live FX API rates transformed via PySpark",
    schedule="0 6 * * *",                                # Runs every day at 06:00 AM
    start_date=datetime(2026, 1, 1),
    catchup=False,                                       # Prevents backfilling old historical dates on startup
    tags=["pyspark", "etl", "fx-rates"],
) as dag:

    # Task 1: Simulate nightly mainframe .dat export
    generate_sales_task = BashOperator(
        task_id="generate_legacy_sales_dat",
        bash_command="cd /opt/airflow && python jobs/generate_sales_dat.py",
    )

    fetch_fx_task = BashOperator(
        task_id="fetch_live_fx_rates",
        bash_command="cd /opt/airflow && python jobs/fetch_fx_rates.py",
    )

    spark_transform_task = BashOperator(
        task_id="run_pyspark_etl",
        bash_command="cd /opt/airflow && python jobs/spark_transform.py",
    )


    # Orchestration dependency: run ingestion tasks in parallel, then run PySpark once both succeed
    [generate_sales_task, fetch_fx_task] >> spark_transform_task
