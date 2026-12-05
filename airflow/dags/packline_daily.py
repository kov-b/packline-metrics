"""Daily rebuild of the Packline machine-hour warehouse."""

from datetime import datetime

from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG(
    dag_id="packline_daily_warehouse",
    start_date=datetime(2026, 12, 1),
    schedule="0 6 * * *",
    catchup=False,
    tags=["packline", "warehouse"],
) as dag:
    BashOperator(
        task_id="spark_warehouse",
        bash_command="python -m src.packline.spark_warehouse --rows 100000 --metrics metrics/spark-warehouse.json",
    )
