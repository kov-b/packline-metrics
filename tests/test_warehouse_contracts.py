from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_redshift_model_has_distribution_and_sort_keys():
    ddl = (ROOT / "sql" / "redshift" / "001_warehouse.sql").read_text(encoding="utf-8")
    assert "DISTKEY (machine_id)" in ddl
    assert "SORTKEY (hour_ts, facility_id)" in ddl
    assert "DISTSTYLE ALL" in ddl
    assert "ds.feature_machine_hour" in ddl


def test_analyst_role_cannot_read_quarantine():
    grants = (ROOT / "sql" / "redshift" / "002_grants.sql").read_text(encoding="utf-8")
    analyst_grants = [
        line
        for line in grants.splitlines()
        if "analyst_packaging" in line and line.strip().startswith("GRANT")
    ]
    assert "GRANT SELECT ON mart.fact_machine_hour TO ROLE analyst_packaging;" in analyst_grants
    assert all("quarantine" not in line for line in analyst_grants)
    assert "GRANT SELECT ON ops.quarantine_event TO ROLE ops_quality;" in grants


def test_spark_marts_do_not_project_operator_identifier():
    mart_sql = "\n".join(
        path.read_text(encoding="utf-8")
        for path in (ROOT / "sql" / "spark").glob("*.sql")
    )
    assert "operator_id_hashed" not in mart_sql


def test_airflow_dag_runs_warehouse():
    dag = (ROOT / "airflow" / "dags" / "packline_daily.py").read_text(encoding="utf-8")
    assert 'dag_id="packline_daily_warehouse"' in dag
    assert "src.packline.spark_warehouse" in dag
