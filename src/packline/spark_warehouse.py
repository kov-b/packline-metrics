"""Spark ELT from raw automation events into an hourly OEE mart.

The job deduplicates on event_id, quarantines rows that fail validation,
pairs downtime start/end intervals, and writes a machine-hour fact that
matches the Redshift serving model.
"""

from __future__ import annotations

import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = ROOT / "sql" / "spark"
MACHINE_DIM = (("M-01", 1.5), ("M-02", 2.0))
# Redshift COPY reads every object under a prefix, so skip Spark's _SUCCESS files.
NO_SUCCESS_MARKER = "spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs"
MART_COLUMNS = {
    "facility_id",
    "line_id",
    "machine_id",
    "hour_ts",
    "total_units",
    "defect_units",
    "defect_events",
    "downtime_sec",
    "planned_sec",
    "run_sec",
    "availability",
    "performance",
    "quality",
    "oee",
}


def build_session(app_name: str = "packline-warehouse") -> SparkSession:
    # PACKLINE_SPARK_MASTER=cluster leaves the master to the cluster manager (EMR Serverless).
    if os.environ.get("PACKLINE_SPARK_MASTER", "local[2]") == "cluster":
        return (
            SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.adaptive.enabled", "true")
            .config(NO_SUCCESS_MARKER, "false")
            .getOrCreate()
        )
    # Workers must use the same interpreter as the driver.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    warehouse_dir = ROOT / "data" / "spark-work" / "warehouse"
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(warehouse_dir))
        .config(NO_SUCCESS_MARKER, "false")
        .getOrCreate()
    )


def _read_sql(name: str) -> str:
    path = SQL_DIR / name
    if path.exists():
        return path.read_text(encoding="utf-8")
    # On EMR the code ships as a --py-files zip with the SQL bundled inside the package.
    import pkgutil

    data = pkgutil.get_data("src.packline", f"sql_bundle/{name}")
    if data is None:
        raise FileNotFoundError(name)
    return data.decode("utf-8")


def generate_raw_events(path: Path, rows: int, seed: int = 7) -> Dict:
    """Write a deterministic raw feed with paired downtime and labeled bad rows."""
    rng = random.Random(seed)
    path.parent.mkdir(parents=True, exist_ok=True)
    keys = (
        ("FC-AB12", "L1", "M-01"),
        ("FC-AB12", "L2", "M-02"),
        ("FC-CD34", "L1", "M-01"),
        ("FC-CD34", "L2", "M-02"),
    )
    start = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    bad_count = max(4, rows // 500)
    duplicate_target = max(1, rows // 100)
    records: List[dict] = []

    for hour in range(24):
        for facility, line, machine in keys:
            base = start + timedelta(hours=hour)
            duration_min = 5 + (hour % 8)
            down_start = base + timedelta(minutes=10)
            down_end = down_start + timedelta(minutes=duration_min)
            records.append(
                _event(
                    f"evt-dt-s-{facility}-{line}-{machine}-{hour:02d}",
                    down_start,
                    facility,
                    line,
                    machine,
                    "downtime_start",
                    0,
                    "error",
                    "DT-01",
                )
            )
            records.append(
                _event(
                    f"evt-dt-e-{facility}-{line}-{machine}-{hour:02d}",
                    down_end,
                    facility,
                    line,
                    machine,
                    "downtime_end",
                    0,
                    "ok",
                    None,
                )
            )

    tick_budget = max(rows - len(records) - bad_count, len(keys) * 24)
    for i in range(tick_budget):
        facility, line, machine = keys[i % len(keys)]
        hour = i % 24
        # Stay outside the downtime window, which begins at minute 10.
        second = 30 if i % 5 else 40 * 60
        event_ts = start + timedelta(hours=hour, seconds=second)
        if i % 11 == 0:
            event_type = "defect_event"
            units = rng.randint(1, 2)
            status = "warning"
            error_code = "DEF-17"
        else:
            event_type = "throughput_tick"
            units = rng.randint(1, 20)
            status = "ok"
            error_code = None
        records.append(
            _event(
                f"evt-{i:08d}",
                event_ts,
                facility,
                line,
                machine,
                event_type,
                units,
                status,
                error_code,
            )
        )

    duplicate_ids = []
    duplicates = []
    for record in records:
        if record["event_type"] != "throughput_tick":
            continue
        duplicates.append(dict(record))
        duplicate_ids.append(record["event_id"])
        if len(duplicates) >= duplicate_target:
            break
    records.extend(duplicates)

    quarantine_ids = []
    for j in range(bad_count):
        event_id = f"bad-{j:08d}"
        quarantine_ids.append(event_id)
        records.append(
            _event(
                event_id,
                start,
                "FC-AB12",
                "L1",
                "M-01",
                "not_real",
                1,
                "ok",
                None,
            )
        )

    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, separators=(",", ":")) + "\n")

    return {
        "written_rows": len(records),
        "duplicate_extra_rows": len(duplicate_ids),
        "quarantine_ids": quarantine_ids,
        "good_event_ids": len(records) - len(duplicate_ids) - len(quarantine_ids),
    }


def _event(
    event_id: str,
    event_ts: datetime,
    facility: str,
    line: str,
    machine: str,
    event_type: str,
    units: int,
    status: str,
    error_code: Optional[str],
) -> dict:
    return {
        "event_id": event_id,
        "event_ts": event_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "facility_id": facility,
        "line_id": line,
        "machine_id": machine,
        "event_type": event_type,
        "sku_id": "SKU-100",
        "units": units,
        "status": status,
        "error_code": error_code,
        "operator_id_hashed": "h_redacted",
    }


def _prepare_views(spark: SparkSession, input_path, schema=None) -> None:
    reader = spark.read.schema(schema) if schema is not None else spark.read
    raw = reader.json(str(input_path))
    raw = raw.withColumn(
        "event_ts_parsed",
        F.to_timestamp(F.col("event_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
    )
    raw.createOrReplaceTempView("raw_events")
    spark.sql(_read_sql("silver_events.sql")).createOrReplaceTempView("silver_events")
    spark.sql(_read_sql("quarantine_events.sql")).createOrReplaceTempView("quarantine_events")
    dim = spark.createDataFrame(list(MACHINE_DIM), ["machine_id", "ideal_cycle_sec"])
    dim.createOrReplaceTempView("dim_machine")


def run_warehouse(
    spark: SparkSession,
    input_path: Path,
    output_dir: Path,
    optimized: bool = True,
    quarantine_ids: Optional[List[str]] = None,
) -> Dict:
    started = time.perf_counter()
    output_dir.mkdir(parents=True, exist_ok=True)
    if optimized:
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    else:
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

    _prepare_views(spark, input_path)
    fact = spark.sql(_read_sql("fact_machine_hour.sql"))
    line = spark.sql(_read_sql("fact_line_day.sql"))
    fact.createOrReplaceTempView("fact_machine_hour")
    line.createOrReplaceTempView("fact_line_day")

    units_checksum = fact.agg(F.sum("total_units").alias("units")).collect()[0]["units"]
    fact_rows = fact.count()
    if optimized:
        (
            fact.write.mode("overwrite")
            .partitionBy("facility_id")
            .parquet(str(output_dir / "fact_machine_hour"))
        )
        (
            line.write.mode("overwrite")
            .partitionBy("facility_id")
            .parquet(str(output_dir / "fact_line_day"))
        )
    else:
        fact.coalesce(1).write.mode("overwrite").json(str(output_dir / "fact_machine_hour_json"))
        line.coalesce(1).write.mode("overwrite").json(str(output_dir / "fact_line_day_json"))

    silver_rows = spark.table("silver_events").count()
    distinct_silver = spark.sql("SELECT COUNT(DISTINCT event_id) AS c FROM silver_events").collect()[0]["c"]
    quarantine_rows = spark.table("quarantine_events").count()
    recall = None
    if quarantine_ids:
        found = {
            row["event_id"]
            for row in spark.table("quarantine_events").select("event_id").collect()
        }
        expected = set(quarantine_ids)
        recall = round(len(expected & found) / len(expected), 4) if expected else None

    mart_columns = set(fact.columns)
    elapsed = time.perf_counter() - started
    return {
        "mode": "optimized" if optimized else "baseline",
        "latency_seconds": round(elapsed, 4),
        "silver_rows": silver_rows,
        "duplicate_keys_remaining_in_silver": int(silver_rows - distinct_silver),
        "quarantine_rows": quarantine_rows,
        "quarantine_recall": recall,
        "fact_machine_hour_rows": fact_rows,
        "units_checksum": int(units_checksum or 0),
        "analyst_mart_contains_operator_id": "operator_id_hashed" in mart_columns
        or "operator_id_hashed" in set(spark.table("silver_events").columns),
        "mart_columns_are_governed": mart_columns == MART_COLUMNS,
    }


def time_query(spark: SparkSession, sql: str) -> float:
    started = time.perf_counter()
    spark.sql(sql).collect()
    return round(time.perf_counter() - started, 4)


def run_benchmark(spark: SparkSession, rows: int, work_dir: Path, seed: int = 7) -> Dict:
    raw_path = work_dir / "raw_events.jsonl"
    meta = generate_raw_events(raw_path, rows=rows, seed=seed)
    baseline = run_warehouse(
        spark,
        raw_path,
        work_dir / "baseline",
        optimized=False,
        quarantine_ids=meta["quarantine_ids"],
    )
    optimized = run_warehouse(
        spark,
        raw_path,
        work_dir / "optimized",
        optimized=True,
        quarantine_ids=meta["quarantine_ids"],
    )
    silver = spark.table("silver_events").cache()
    silver.count()
    silver.createOrReplaceTempView("silver_events")
    fact = spark.table("fact_machine_hour").cache()
    fact.count()
    fact.createOrReplaceTempView("fact_machine_hour")
    silver_query_seconds = time_query(spark, _read_sql("fact_machine_hour.sql"))
    mart_query_seconds = time_query(
        spark,
        """
        SELECT facility_id, ROUND(AVG(oee), 4) AS avg_oee, SUM(total_units) AS total_units
        FROM fact_machine_hour
        GROUP BY facility_id
        """,
    )
    baseline_seconds = baseline["latency_seconds"]
    optimized_seconds = optimized["latency_seconds"]
    transform_reduction = (
        round(100.0 * (baseline_seconds - optimized_seconds) / baseline_seconds, 2)
        if baseline_seconds
        else 0.0
    )
    query_reduction = (
        round(100.0 * (silver_query_seconds - mart_query_seconds) / silver_query_seconds, 2)
        if silver_query_seconds
        else 0.0
    )
    return {
        "engine": "Apache Spark local mode, 2 cores",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "requested_rows": rows,
        "input_rows": meta["written_rows"],
        "good_event_ids": meta["good_event_ids"],
        "duplicate_extra_rows": meta["duplicate_extra_rows"],
        "duplicate_keys_remaining_in_silver": optimized["duplicate_keys_remaining_in_silver"],
        "quarantine_rows": optimized["quarantine_rows"],
        "quarantine_recall": optimized["quarantine_recall"],
        "fact_machine_hour_rows": optimized["fact_machine_hour_rows"],
        "units_checksum": optimized["units_checksum"],
        "checksums_match": baseline["units_checksum"] == optimized["units_checksum"],
        "analyst_mart_contains_operator_id": optimized["analyst_mart_contains_operator_id"],
        "baseline_transform_seconds": baseline_seconds,
        "optimized_transform_seconds": optimized_seconds,
        "transform_runtime_reduction_pct": transform_reduction,
        "silver_query_seconds": silver_query_seconds,
        "mart_query_seconds": mart_query_seconds,
        "mart_query_reduction_pct": query_reduction,
    }


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Build the Spark OEE warehouse and benchmark it.")
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--metrics", type=Path, default=Path("metrics/spark-warehouse.json"))
    parser.add_argument("--work-dir", type=Path, default=Path("data/spark-work/benchmark"))
    args = parser.parse_args()

    spark = build_session()
    try:
        payload = run_benchmark(spark, rows=args.rows, work_dir=args.work_dir)
    finally:
        spark.stop()
    args.metrics.parent.mkdir(parents=True, exist_ok=True)
    args.metrics.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(payload, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
