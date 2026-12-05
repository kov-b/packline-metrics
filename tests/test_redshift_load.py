import pytest

from src.packline import redshift_load
from src.packline.pipeline import SERVING_COLUMNS


def test_merge_sql_updates_non_key_columns_and_inserts_all():
    statements = redshift_load.render_table_sql("fact_machine_hour", "s3://lake", "2026-12-01")
    create, copy, merge = statements
    assert create == "CREATE TEMP TABLE stage_fact_machine_hour (LIKE mart.fact_machine_hour)"
    assert "FROM 's3://lake/curated/marts/fact_machine_hour/run_date=2026-12-01/'" in copy
    assert "IAM_ROLE default" in copy and "FORMAT AS PARQUET" in copy
    assert merge.startswith("MERGE INTO mart.fact_machine_hour\nUSING stage_fact_machine_hour s")
    assert "mart.fact_machine_hour.hour_ts = s.hour_ts" in merge
    assert "oee = s.oee" in merge
    assert "hour_ts = s.hour_ts," not in merge  # keys are matched, never updated
    columns = [name for name, _ in SERVING_COLUMNS["fact_machine_hour"]]
    assert merge.endswith(f"INSERT VALUES ({', '.join('s.' + c for c in columns)})")


def test_load_covers_both_marts_with_explicit_role():
    statements = redshift_load.render_load_sql("s3://lake/", "2026-12-01", "arn:aws:iam::123456789012:role/x")
    assert len(statements) == 6
    assert sum(s.startswith("MERGE INTO mart.fact_line_day") for s in statements) == 1
    assert all("//curated" not in s for s in statements)
    assert "IAM_ROLE 'arn:aws:iam::123456789012:role/x'" in statements[1]


def test_rejects_local_lake():
    with pytest.raises(ValueError):
        redshift_load.render_table_sql("fact_line_day", "data/lake", "2026-12-01")


def test_local_lake_is_skipped_by_cli(capsys):
    assert redshift_load.main(["--lake", "data/lake", "--run-date", "2026-12-01"]) == 0
    assert "skipping" in capsys.readouterr().out


class _FakeDataApi:
    def __init__(self, final_status):
        self.final_status = final_status
        self.sqls = None
        self.polls = 0

    def batch_execute_statement(self, WorkgroupName, Database, Sqls):
        self.sqls = Sqls
        return {"Id": "stmt-1"}

    def describe_statement(self, Id):
        self.polls += 1
        status = "STARTED" if self.polls < 2 else self.final_status
        return {"Status": status, "Error": "boom" if status == "FAILED" else None}

    def cancel_statement(self, Id):
        pass


def test_execute_sends_one_batch_and_waits():
    client = _FakeDataApi("FINISHED")
    statements = redshift_load.render_load_sql("s3://lake", "2026-12-01")
    result = redshift_load.execute(statements, "wg", "dev", client=client, poll_seconds=0)
    assert client.sqls == statements
    assert result["status"] == "FINISHED"


def test_execute_raises_on_failure():
    with pytest.raises(RuntimeError, match="FAILED: boom"):
        redshift_load.execute(["SELECT 1"], "wg", "dev", client=_FakeDataApi("FAILED"), poll_seconds=0)
