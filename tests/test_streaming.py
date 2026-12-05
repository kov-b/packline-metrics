import json

from src.packline import pipeline, spark_streaming

RUN_DATE = "2026-12-04"


def test_stream_matches_silver_after_dedupe(spark, tmp_path):
    lake = str(tmp_path / "lake")
    meta = pipeline.generate(spark, lake, RUN_DATE, rows=2000)
    pipeline.transform(spark, lake, RUN_DATE)

    streamed = spark_streaming.run_stream(spark, lake, RUN_DATE)
    result = spark_streaming.reconcile(spark, lake, RUN_DATE)

    # Duplicates and labeled bad rows are in the raw feed but must not be counted.
    assert meta["duplicate_extra_rows"] > 0 and meta["labeled_bad_rows"] > 0
    assert streamed["streamed_events"] == meta["good_event_ids"]
    assert result["reconciled"] is True
    assert result["machines"] == 4
    assert result["stream_events"] == result["silver_events"]


def test_reconcile_reports_missing_stream_events(spark, tmp_path):
    lake = str(tmp_path / "lake")
    pipeline.generate(spark, lake, RUN_DATE, rows=1000)
    pipeline.transform(spark, lake, RUN_DATE)
    spark_streaming.run_stream(spark, lake, RUN_DATE)

    # Drop one machine's minute rows to simulate a stream that missed data.
    path = spark_streaming.stream_dir(lake, RUN_DATE)
    counts = spark.read.parquet(path)
    kept = counts.filter(~((counts.machine_id == "M-02") & (counts.facility_id == "FC-CD34"))).cache()
    kept.count()
    kept.write.mode("overwrite").parquet(path + "_tmp")
    spark.read.parquet(path + "_tmp").write.mode("overwrite").parquet(path)

    result = spark_streaming.reconcile(spark, lake, RUN_DATE)
    assert result["reconciled"] is False
    assert result["mismatched_machines"] == 1
    assert result["mismatches"][0]["machine_id"] == "M-02"
    assert result["mismatches"][0]["stream_events"] == 0


def test_stream_rerun_is_idempotent(spark, tmp_path):
    lake = str(tmp_path / "lake")
    pipeline.generate(spark, lake, RUN_DATE, rows=500)
    first = spark_streaming.run_stream(spark, lake, RUN_DATE, checkpoint_root=str(tmp_path / "ck1"))
    second = spark_streaming.run_stream(spark, lake, RUN_DATE, checkpoint_root=str(tmp_path / "ck2"))
    assert first == second
    assert json.dumps(first)
