import re
from pathlib import Path

import pytest

from src.packline import pipeline

ROOT = Path(__file__).resolve().parents[1]
RUN_DATE = "2026-12-02"


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory):
    root = str(tmp_path_factory.mktemp("lake"))
    summary = pipeline.run_all(spark, root, RUN_DATE, rows=3000)
    return root, summary


def test_run_all_passes_gate_and_publishes(lake):
    _, summary = lake
    assert summary["quality_gate"]["passed"] is True
    assert summary["transform"]["duplicate_keys_remaining_in_silver"] == 0
    assert summary["transform"]["labeled_bad_row_recall"] == 1.0
    assert summary["transform"]["raw_rows"] == summary["generate"]["written_rows"]
    assert summary["publish"]["published_rows"]["fact_machine_hour"] == 96


def test_published_marts_use_serving_types(spark, lake):
    root, _ = lake
    for table, columns in pipeline.SERVING_COLUMNS.items():
        frame = spark.read.parquet(pipeline.mart_dir(root, table, RUN_DATE))
        assert [(f.name, f.dataType.simpleString()) for f in frame.schema.fields] == columns


def test_rerun_is_idempotent(spark, lake):
    root, summary = lake
    before = sorted(spark.read.parquet(pipeline.mart_dir(root, "fact_machine_hour", RUN_DATE)).collect())
    again = pipeline.run_all(spark, root, RUN_DATE, rows=3000)
    after = sorted(spark.read.parquet(pipeline.mart_dir(root, "fact_machine_hour", RUN_DATE)).collect())
    assert before == after
    assert again["transform"]["units_checksum"] == summary["transform"]["units_checksum"]


def test_failed_gate_blocks_publish(spark, tmp_path):
    root = str(tmp_path / "lake")
    pipeline.generate(spark, root, RUN_DATE, rows=1000)
    pipeline.transform(spark, root, RUN_DATE)
    with pytest.raises(pipeline.QualityGateFailed):
        pipeline.gate(spark, root, RUN_DATE, max_quarantine_rate=0.0)
    with pytest.raises(pipeline.QualityGateFailed):
        pipeline.publish(spark, root, RUN_DATE)


def test_gate_flags_each_broken_check():
    metrics = {
        "run_date": RUN_DATE,
        "quarantine_rate": 0.2,
        "duplicate_keys_remaining_in_silver": 3,
        "fact_machine_hour_rows": 0,
        "fact_line_day_rows": 4,
        "analyst_mart_contains_operator_id": True,
        "labeled_bad_row_recall": 0.5,
    }
    result = pipeline.evaluate_gate(metrics, max_quarantine_rate=0.05)
    assert result["passed"] is False
    assert result["failed_checks"] == [
        "all_labeled_bad_rows_quarantined",
        "machine_hour_mart_not_empty",
        "no_duplicate_keys_in_silver",
        "no_operator_identifier_in_marts",
        "quarantine_rate_within_threshold",
    ]


def test_serving_columns_match_redshift_ddl_order():
    ddl = (ROOT / "sql" / "redshift" / "001_warehouse.sql").read_text(encoding="utf-8")
    for table, columns in pipeline.SERVING_COLUMNS.items():
        body = re.search(rf"CREATE TABLE IF NOT EXISTS mart\.{table} \((.*?)\n\)", ddl, re.S).group(1)
        ddl_columns = [line.strip().split()[0] for line in body.strip().splitlines()]
        assert ddl_columns == [name for name, _ in columns]


def test_quarantine_metric_matches_alarm_dimensions():
    class _Client:
        def put_metric_data(self, **kwargs):
            self.kwargs = kwargs

    client = _Client()
    pipeline._cloudwatch_put(client, 0.002)
    datum = client.kwargs["MetricData"][0]
    assert client.kwargs["Namespace"] == "Packline/ETL"
    assert datum["MetricName"] == "QuarantineRate" and datum["Value"] == 0.002
    assert datum["Dimensions"] == [{"Name": "Pipeline", "Value": "packline_daily"}]
    tf = (ROOT / "infra" / "terraform" / "main.tf").read_text(encoding="utf-8")
    assert 'Pipeline = "packline_daily"' in tf and 'namespace           = "Packline/ETL"' in tf
