"""Date-partitioned Packline pipeline: generate, transform, quality gate, publish.

The pipeline follows write-audit-publish. ``transform`` writes silver, quarantine,
and candidate marts under ``staging/``. ``gate`` reads that run's metrics and fails
the run if a check breaks. ``publish`` copies the candidates into ``curated/marts/``
only after the gate has passed. Every write overwrites exactly one ``run_date``
path, so reruns and backfills are idempotent.

The lake root can be a local directory or an ``s3://`` URI (EMR Serverless).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from src.packline.spark_warehouse import _prepare_views, _read_sql, build_session

KEYS = (
    ("FC-AB12", "L1", "M-01"),
    ("FC-AB12", "L2", "M-02"),
    ("FC-CD34", "L1", "M-01"),
    ("FC-CD34", "L2", "M-02"),
)

RAW_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_ts", StringType()),
        StructField("facility_id", StringType()),
        StructField("line_id", StringType()),
        StructField("machine_id", StringType()),
        StructField("event_type", StringType()),
        StructField("sku_id", StringType()),
        StructField("units", LongType()),
        StructField("status", StringType()),
        StructField("error_code", StringType()),
        StructField("operator_id_hashed", StringType()),
    ]
)

# Column order and types match sql/redshift/001_warehouse.sql so COPY FROM PARQUET lines up.
SERVING_COLUMNS: Dict[str, List[tuple]] = {
    "fact_machine_hour": [
        ("facility_id", "string"),
        ("line_id", "string"),
        ("machine_id", "string"),
        ("hour_ts", "timestamp"),
        ("total_units", "bigint"),
        ("defect_units", "bigint"),
        ("defect_events", "bigint"),
        ("downtime_sec", "double"),
        ("planned_sec", "double"),
        ("run_sec", "double"),
        ("availability", "double"),
        ("performance", "double"),
        ("quality", "double"),
        ("oee", "double"),
    ],
    "fact_line_day": [
        ("event_date", "date"),
        ("facility_id", "string"),
        ("line_id", "string"),
        ("throughput_units", "bigint"),
        ("defect_units", "bigint"),
        ("defect_events", "bigint"),
        ("total_events", "bigint"),
    ],
}
MART_KEYS = {
    "fact_machine_hour": ("facility_id", "line_id", "machine_id", "hour_ts"),
    "fact_line_day": ("event_date", "facility_id", "line_id"),
}
DEFAULT_MAX_QUARANTINE_RATE = 0.05


class QualityGateFailed(RuntimeError):
    """Raised when a run's metrics break a quality gate check."""


# --------------------------------------------------------------------------- paths


def lake_path(lake: str, *parts: str) -> str:
    return "/".join([lake.rstrip("/"), *parts])


def raw_dir(lake: str, run_date: str) -> str:
    return lake_path(lake, "raw", "events", f"event_date={run_date}")


def silver_dir(lake: str, run_date: str) -> str:
    return lake_path(lake, "curated", "silver", "events", f"run_date={run_date}")


def quarantine_dir(lake: str, run_date: str) -> str:
    return lake_path(lake, "curated", "ops", "quarantine", f"run_date={run_date}")


def staging_mart_dir(lake: str, table: str, run_date: str) -> str:
    return lake_path(lake, "staging", "marts", table, f"run_date={run_date}")


def mart_dir(lake: str, table: str, run_date: str) -> str:
    return lake_path(lake, "curated", "marts", table, f"run_date={run_date}")


def metrics_dir(lake: str, step: str, run_date: str) -> str:
    return lake_path(lake, "metrics", step, f"run_date={run_date}")


# ------------------------------------------------------------------------ generate


def generate(spark: SparkSession, lake: str, run_date: str, rows: int, seed: int = 7) -> Dict:
    """Write a deterministic synthetic raw feed for one day with Spark, so it scales on EMR.

    The feed has paired downtime events, defects, about 1% duplicate copies, and
    labeled bad rows (``bad-*`` ids with an unknown event type) for the quarantine check.
    """
    start = datetime.strptime(run_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start_epoch = int(start.timestamp())
    bad_count = max(4, rows // 500)
    duplicate_target = max(1, rows // 100)
    downtime = _downtime_events(spark, start)
    tick_count = max(rows - downtime.count() - bad_count, len(KEYS) * 24)

    i = F.col("id")
    key_index = (i % len(KEYS) + 1).cast("int")
    is_defect = i % 11 == 0
    seconds = F.lit(start_epoch) + (i % 24) * 3600 + F.when(i % 5 != 0, 30).otherwise(40 * 60)
    hashed = F.xxhash64(i, F.lit(seed))
    ticks = spark.range(tick_count).select(
        i.alias("i"),
        F.concat(F.lit("evt-"), F.lpad(i.cast("string"), 10, "0")).alias("event_id"),
        _iso(F.timestamp_seconds(seconds)).alias("event_ts"),
        F.element_at(F.array(*[F.lit(k[0]) for k in KEYS]), key_index).alias("facility_id"),
        F.element_at(F.array(*[F.lit(k[1]) for k in KEYS]), key_index).alias("line_id"),
        F.element_at(F.array(*[F.lit(k[2]) for k in KEYS]), key_index).alias("machine_id"),
        F.when(is_defect, "defect_event").otherwise("throughput_tick").alias("event_type"),
        F.lit("SKU-100").alias("sku_id"),
        F.when(is_defect, F.pmod(hashed, 2) + 1).otherwise(F.pmod(hashed, 20) + 1).alias("units"),
        F.when(is_defect, "warning").otherwise("ok").alias("status"),
        F.when(is_defect, "DEF-17").otherwise(F.lit(None).cast("string")).alias("error_code"),
        F.lit("h_redacted").alias("operator_id_hashed"),
    )
    duplicates = (
        ticks.filter((F.col("event_type") == "throughput_tick") & (F.col("i") < 2 * duplicate_target + 22))
        .orderBy("i")
        .limit(duplicate_target)
    )
    bad = spark.range(bad_count).select(
        F.concat(F.lit("bad-"), F.lpad(F.col("id").cast("string"), 8, "0")).alias("event_id"),
        F.lit(start.strftime("%Y-%m-%dT%H:%M:%SZ")).alias("event_ts"),
        F.lit("FC-AB12").alias("facility_id"),
        F.lit("L1").alias("line_id"),
        F.lit("M-01").alias("machine_id"),
        F.lit("not_real").alias("event_type"),
        F.lit("SKU-100").alias("sku_id"),
        F.lit(1).cast("long").alias("units"),
        F.lit("ok").alias("status"),
        F.lit(None).cast("string").alias("error_code"),
        F.lit("h_redacted").alias("operator_id_hashed"),
    )
    columns = [field.name for field in RAW_SCHEMA.fields]
    feed = (
        ticks.select(*columns)
        .unionByName(duplicates.select(*columns))
        .unionByName(downtime.select(*columns))
        .unionByName(bad.select(*columns))
    )
    feed.write.mode("overwrite").json(raw_dir(lake, run_date))
    good = tick_count + downtime.count()
    return {
        "run_date": run_date,
        "written_rows": good + duplicate_target + bad_count,
        "good_event_ids": good,
        "duplicate_extra_rows": duplicate_target,
        "labeled_bad_rows": bad_count,
    }


def _iso(column):
    return F.date_format(column, "yyyy-MM-dd'T'HH:mm:ss'Z'")


def _downtime_events(spark: SparkSession, start: datetime) -> DataFrame:
    rows = []
    for hour in range(24):
        for facility, line, machine in KEYS:
            down_start = start + timedelta(hours=hour, minutes=10)
            down_end = down_start + timedelta(minutes=5 + (hour % 8))
            suffix = f"{facility}-{line}-{machine}-{start:%Y%m%d}-{hour:02d}"
            for kind, ts, status, code in (
                ("downtime_start", down_start, "error", "DT-01"),
                ("downtime_end", down_end, "ok", None),
            ):
                rows.append(
                    (
                        f"evt-dt-{'s' if kind.endswith('start') else 'e'}-{suffix}",
                        ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        facility,
                        line,
                        machine,
                        kind,
                        "SKU-100",
                        0,
                        status,
                        code,
                        "h_redacted",
                    )
                )
    return spark.createDataFrame(rows, RAW_SCHEMA)


# ----------------------------------------------------------------------- transform


def serving_frame(frame: DataFrame, table: str) -> DataFrame:
    """Project a mart into the exact Redshift column order and types."""
    return frame.select(*[F.col(name).cast(kind).alias(name) for name, kind in SERVING_COLUMNS[table]])


def transform(spark: SparkSession, lake: str, run_date: str) -> Dict:
    started = time.perf_counter()
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    _prepare_views(spark, raw_dir(lake, run_date), schema=RAW_SCHEMA)

    raw_stats = spark.sql(
        """
        SELECT
          COUNT(*) AS raw_rows,
          COUNT(DISTINCT event_id) AS raw_event_ids,
          COUNT(DISTINCT CASE WHEN event_id LIKE 'bad-%' THEN event_id END) AS labeled_bad_rows
        FROM raw_events
        """
    ).collect()[0]

    spark.table("silver_events").write.mode("overwrite").parquet(silver_dir(lake, run_date))
    spark.read.parquet(silver_dir(lake, run_date)).createOrReplaceTempView("silver_events")
    spark.table("quarantine_events").write.mode("overwrite").parquet(quarantine_dir(lake, run_date))
    quarantine = spark.read.parquet(quarantine_dir(lake, run_date))

    dim = spark.createDataFrame([("M-01", 1.5), ("M-02", 2.0)], ["machine_id", "ideal_cycle_sec"])
    dim.createOrReplaceTempView("dim_machine")
    marts = {
        "fact_machine_hour": serving_frame(spark.sql(_read_sql("fact_machine_hour.sql")), "fact_machine_hour"),
        "fact_line_day": serving_frame(spark.sql(_read_sql("fact_line_day.sql")), "fact_line_day"),
    }
    for table, frame in marts.items():
        frame.coalesce(1).write.mode("overwrite").parquet(staging_mart_dir(lake, table, run_date))
    fact = spark.read.parquet(staging_mart_dir(lake, "fact_machine_hour", run_date))
    line = spark.read.parquet(staging_mart_dir(lake, "fact_line_day", run_date))

    silver_stats = spark.sql(
        "SELECT COUNT(*) AS silver_rows, COUNT(DISTINCT event_id) AS silver_ids FROM silver_events"
    ).collect()[0]
    quarantine_rows = quarantine.count()
    quarantined_labeled = quarantine.filter(F.col("event_id").startswith("bad-")).count()
    labeled = raw_stats["labeled_bad_rows"]
    metrics = {
        "run_date": run_date,
        "spark_version": spark.version,
        "spark_master": spark.sparkContext.master,
        "raw_rows": raw_stats["raw_rows"],
        "raw_event_ids": raw_stats["raw_event_ids"],
        "silver_rows": silver_stats["silver_rows"],
        "duplicate_keys_remaining_in_silver": silver_stats["silver_rows"] - silver_stats["silver_ids"],
        "quarantine_rows": quarantine_rows,
        "quarantine_rate": round(quarantine_rows / raw_stats["raw_event_ids"], 6)
        if raw_stats["raw_event_ids"]
        else 0.0,
        "labeled_bad_rows": labeled,
        "labeled_bad_row_recall": round(quarantined_labeled / labeled, 4) if labeled else None,
        "fact_machine_hour_rows": fact.count(),
        "fact_line_day_rows": line.count(),
        "units_checksum": int(fact.agg(F.sum("total_units")).collect()[0][0] or 0),
        "analyst_mart_contains_operator_id": any(
            "operator" in column for column in fact.columns + line.columns
        ),
        "transform_seconds": round(time.perf_counter() - started, 3),
    }
    _write_json(spark, metrics, metrics_dir(lake, "transform", run_date))
    return metrics


# --------------------------------------------------------------------- quality gate


def evaluate_gate(metrics: Dict, max_quarantine_rate: float = DEFAULT_MAX_QUARANTINE_RATE) -> Dict:
    """Pure check logic so it can be unit tested without Spark."""
    checks = {
        "quarantine_rate_within_threshold": metrics["quarantine_rate"] <= max_quarantine_rate,
        "no_duplicate_keys_in_silver": metrics["duplicate_keys_remaining_in_silver"] == 0,
        "machine_hour_mart_not_empty": metrics["fact_machine_hour_rows"] > 0,
        "line_day_mart_not_empty": metrics["fact_line_day_rows"] > 0,
        "no_operator_identifier_in_marts": not metrics["analyst_mart_contains_operator_id"],
    }
    if metrics.get("labeled_bad_row_recall") is not None:
        checks["all_labeled_bad_rows_quarantined"] = metrics["labeled_bad_row_recall"] == 1.0
    failed = sorted(name for name, ok in checks.items() if not ok)
    return {
        "run_date": metrics["run_date"],
        "max_quarantine_rate": max_quarantine_rate,
        "quarantine_rate": metrics["quarantine_rate"],
        "checks": checks,
        "failed_checks": failed,
        "passed": not failed,
    }


def gate(
    spark: SparkSession,
    lake: str,
    run_date: str,
    max_quarantine_rate: float = DEFAULT_MAX_QUARANTINE_RATE,
    publish_cloudwatch: bool = False,
) -> Dict:
    metrics = _read_json(spark, metrics_dir(lake, "transform", run_date))
    result = evaluate_gate(metrics, max_quarantine_rate)
    if publish_cloudwatch:
        _put_quarantine_metric(result["quarantine_rate"], run_date)
    _write_json(spark, result, metrics_dir(lake, "quality_gate", run_date))
    if not result["passed"]:
        raise QualityGateFailed(f"{run_date}: failed checks {result['failed_checks']}")
    return result


def _put_quarantine_metric(rate: float, run_date: str) -> None:
    # Publishing is monitoring, not a gate check, so a missing SDK or a failed call only warns.
    try:
        import boto3
    except ImportError:
        print(f"{run_date}: boto3 not installed, QuarantineRate not published", file=sys.stderr)
        return
    try:
        _cloudwatch_put(boto3.client("cloudwatch"), rate)
    except Exception as exc:  # noqa: BLE001
        print(f"{run_date}: QuarantineRate not published: {exc}", file=sys.stderr)


def _cloudwatch_put(client, rate: float) -> None:
    client.put_metric_data(
        Namespace="Packline/ETL",
        MetricData=[
            {
                "MetricName": "QuarantineRate",
                "Value": rate,
                "Unit": "None",
                "Dimensions": [{"Name": "Pipeline", "Value": "packline_daily"}],
            }
        ],
    )


# -------------------------------------------------------------------------- publish


def publish(spark: SparkSession, lake: str, run_date: str) -> Dict:
    result = _read_json(spark, metrics_dir(lake, "quality_gate", run_date))
    if not result.get("passed"):
        raise QualityGateFailed(f"{run_date}: quality gate has not passed, refusing to publish")
    published = {}
    for table in SERVING_COLUMNS:
        frame = spark.read.parquet(staging_mart_dir(lake, table, run_date))
        frame.coalesce(1).write.mode("overwrite").parquet(mart_dir(lake, table, run_date))
        published[table] = spark.read.parquet(mart_dir(lake, table, run_date)).count()
    return {"run_date": run_date, "published_rows": published}


# ---------------------------------------------------------------------------- utils


def _write_json(spark: SparkSession, payload: Dict, path: str) -> None:
    spark.createDataFrame([(json.dumps(payload, sort_keys=True),)], ["value"]).coalesce(1).write.mode(
        "overwrite"
    ).text(path)


def _read_json(spark: SparkSession, path: str) -> Dict:
    return json.loads(spark.read.text(path).collect()[0]["value"])


def run_all(
    spark: SparkSession,
    lake: str,
    run_date: str,
    rows: Optional[int],
    max_quarantine_rate: float = DEFAULT_MAX_QUARANTINE_RATE,
    publish_cloudwatch: bool = False,
) -> Dict:
    started = time.perf_counter()
    summary: Dict = {"run_date": run_date}
    if rows:
        step = time.perf_counter()
        summary["generate"] = generate(spark, lake, run_date, rows)
        summary["generate"]["seconds"] = round(time.perf_counter() - step, 3)
    summary["transform"] = transform(spark, lake, run_date)
    summary["quality_gate"] = gate(spark, lake, run_date, max_quarantine_rate, publish_cloudwatch)
    summary["publish"] = publish(spark, lake, run_date)
    summary["total_seconds"] = round(time.perf_counter() - started, 3)
    summary["generated_at_utc"] = datetime.now(timezone.utc).isoformat()
    return summary


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run one Packline pipeline step for a run date.")
    parser.add_argument("step", choices=["generate", "transform", "gate", "publish", "run-all"])
    parser.add_argument("--lake", default="data/lake", help="Local directory or s3:// URI")
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--rows", type=int, default=None, help="Rows to generate (generate, run-all)")
    parser.add_argument("--max-quarantine-rate", type=float, default=DEFAULT_MAX_QUARANTINE_RATE)
    parser.add_argument("--publish-cloudwatch", action="store_true")
    parser.add_argument("--summary-out", type=Path, default=None, help="Local JSON file for the result")
    args = parser.parse_args(argv)
    datetime.strptime(args.run_date, "%Y-%m-%d")

    spark = build_session(f"packline-{args.step}-{args.run_date}")
    try:
        if args.step == "generate":
            result = generate(spark, args.lake, args.run_date, args.rows or 100000)
        elif args.step == "transform":
            result = transform(spark, args.lake, args.run_date)
        elif args.step == "gate":
            result = gate(spark, args.lake, args.run_date, args.max_quarantine_rate, args.publish_cloudwatch)
        elif args.step == "publish":
            result = publish(spark, args.lake, args.run_date)
        else:
            result = run_all(
                spark, args.lake, args.run_date, args.rows, args.max_quarantine_rate, args.publish_cloudwatch
            )
    except QualityGateFailed as exc:
        print(f"quality gate failed: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()

    text = json.dumps(result, indent=2, sort_keys=True)
    print(text)
    if args.summary_out:
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(text + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
