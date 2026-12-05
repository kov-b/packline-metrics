"""Daily Packline warehouse run, one task per write-audit-publish step.

generate_raw -> transform -> quality_gate -> publish_marts -> load_redshift
                         \\-> stream_counts -> reconcile_stream

Every task works on the ``{{ ds }}`` partition and overwrites only that partition,
so retries and ``airflow dags backfill`` are safe to repeat. The quality gate exits
non-zero when a check fails, which stops publish and the Redshift load for that day.

Airflow Variables:
  packline_lake                 lake root, local path or s3:// URI (default data/lake)
  packline_rows                 synthetic rows per day (default 100000)
  packline_redshift_workgroup   set to load Redshift Serverless; empty prints the SQL only
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

LAKE = "{{ var.value.get('packline_lake', 'data/lake') }}"
ROWS = "{{ var.value.get('packline_rows', '100000') }}"
WORKGROUP = "{{ var.value.get('packline_redshift_workgroup', '') }}"
STEP = "python -m src.packline.pipeline STEP_NAME --lake " + LAKE + " --run-date {{ ds }}"


def step(name: str) -> str:
    # Plain replace, not str.format, so the Jinja braces survive.
    return STEP.replace("STEP_NAME", name)


default_args = {
    "owner": "packline",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=1),
}

with DAG(
    dag_id="packline_daily_warehouse",
    description="Packaging-line OEE warehouse: raw -> silver -> gated marts -> Redshift",
    start_date=datetime(2026, 12, 1),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=3),
    default_args=default_args,
    tags=["packline", "warehouse"],
) as dag:
    generate_raw = BashOperator(
        task_id="generate_raw",
        bash_command=step("generate") + " --rows " + ROWS,
    )
    transform = BashOperator(task_id="transform", bash_command=step("transform"))
    quality_gate = BashOperator(
        task_id="quality_gate",
        bash_command=step("gate") + " --max-quarantine-rate 0.05",
        retries=0,  # A failed check is a data problem, not a transient error.
    )
    publish_marts = BashOperator(task_id="publish_marts", bash_command=step("publish"))
    load_redshift = BashOperator(
        task_id="load_redshift",
        bash_command=(
            "python -m src.packline.redshift_load --lake " + LAKE + " --run-date {{ ds }}"
            " --workgroup '" + WORKGROUP + "'"
            "{{ ' --execute' if var.value.get('packline_redshift_workgroup', '') else '' }}"
        ),
    )
    stream_counts = BashOperator(
        task_id="stream_counts",
        bash_command="python -m src.packline.spark_streaming stream --lake " + LAKE + " --run-date {{ ds }}",
    )
    reconcile_stream = BashOperator(
        task_id="reconcile_stream",
        bash_command="python -m src.packline.spark_streaming reconcile --lake " + LAKE + " --run-date {{ ds }}",
    )

    generate_raw >> transform >> quality_gate >> publish_marts >> load_redshift
    transform >> stream_counts >> reconcile_stream
