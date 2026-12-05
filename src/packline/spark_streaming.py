"""Structured Streaming machine counts and a nightly reconciliation against silver.

``stream`` reads one day's raw files as a stream, drops duplicate events inside a
10-minute watermark, keeps only valid event types, and writes per-machine,
per-minute counts. ``reconcile`` then compares the streamed totals per machine with
the batch silver table. The batch warehouse stays the source of truth; the stream
gives fresher counts, and the reconciliation shows whether the two agree.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.packline.pipeline import RAW_SCHEMA, _write_json, lake_path, metrics_dir, raw_dir, silver_dir
from src.packline.spark_warehouse import build_session

VALID_EVENT_TYPES = ("throughput_tick", "defect_event", "downtime_start", "downtime_end")
WATERMARK = "10 minutes"

STREAM_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("machine_id", StringType()),
    ]
)


def run_machine_counts(spark: SparkSession, input_dir: Path, output_dir: Path) -> int:
    """Smallest possible stream: total rows per machine from a file source."""
    output_dir.mkdir(parents=True, exist_ok=True)
    stream = spark.readStream.schema(STREAM_SCHEMA).json(str(input_dir))
    counts = stream.groupBy("machine_id").count()
    query = (
        counts.writeStream.outputMode("complete")
        .format("memory")
        .queryName("machine_counts")
        .option("checkpointLocation", str(output_dir / "checkpoint"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    total = spark.sql("SELECT SUM(count) AS c FROM machine_counts").collect()[0]["c"]
    return int(total or 0)


def stream_dir(lake: str, run_date: str) -> str:
    return lake_path(lake, "stream", "machine_minute", f"run_date={run_date}")


def windowed_counts(events: DataFrame) -> DataFrame:
    """Dedupe within the watermark and count valid events per machine per minute."""
    return (
        events.withColumn("event_ts", F.to_timestamp("event_ts", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        .where(F.col("event_ts").isNotNull() & F.col("event_type").isin(*VALID_EVENT_TYPES))
        .withWatermark("event_ts", WATERMARK)
        .dropDuplicates(["event_id", "event_ts"])
        .groupBy(F.window("event_ts", "1 minute"), "facility_id", "line_id", "machine_id")
        .agg(F.count("*").alias("events"))
        .select(
            F.col("window.start").alias("minute_ts"),
            "facility_id",
            "line_id",
            "machine_id",
            "events",
        )
    )


def run_stream(spark: SparkSession, lake: str, run_date: str, checkpoint_root: Optional[str] = None) -> Dict:
    """Process every file currently in the day's raw folder, then stop (availableNow)."""
    output = stream_dir(lake, run_date)
    checkpoint = checkpoint_root or lake_path(lake, "_checkpoints", "machine_minute", f"run_date={run_date}")
    events = spark.readStream.schema(RAW_SCHEMA).json(raw_dir(lake, run_date))

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        # Complete mode hands each micro-batch the full result, so overwrite keeps reruns idempotent.
        batch.coalesce(1).write.mode("overwrite").parquet(output)

    query = (
        windowed_counts(events)
        .writeStream.outputMode("complete")
        .foreachBatch(write_batch)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    counts = spark.read.parquet(output)
    return {
        "run_date": run_date,
        "minute_rows": counts.count(),
        "streamed_events": int(counts.agg(F.sum("events")).collect()[0][0] or 0),
    }


def reconcile(spark: SparkSession, lake: str, run_date: str) -> Dict:
    """Compare streamed totals with batch silver per machine; any difference is a mismatch."""
    streamed = (
        spark.read.parquet(stream_dir(lake, run_date))
        .groupBy("facility_id", "line_id", "machine_id")
        .agg(F.sum("events").alias("stream_events"))
    )
    batch = (
        spark.read.parquet(silver_dir(lake, run_date))
        .groupBy("facility_id", "line_id", "machine_id")
        .agg(F.count("*").alias("silver_events"))
    )
    joined = (
        streamed.join(batch, ["facility_id", "line_id", "machine_id"], "full_outer")
        .fillna(0, ["stream_events", "silver_events"])
        .withColumn("difference", F.col("stream_events") - F.col("silver_events"))
        .orderBy("facility_id", "line_id", "machine_id")
    )
    rows = [row.asDict() for row in joined.collect()]
    mismatches = [row for row in rows if row["difference"] != 0]
    result = {
        "run_date": run_date,
        "machines": len(rows),
        "stream_events": sum(row["stream_events"] for row in rows),
        "silver_events": sum(row["silver_events"] for row in rows),
        "mismatched_machines": len(mismatches),
        "mismatches": mismatches,
        "reconciled": not mismatches,
    }
    _write_json(spark, result, metrics_dir(lake, "reconcile", run_date))
    return result


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Stream machine counts or reconcile them with silver.")
    parser.add_argument("step", choices=["stream", "reconcile"])
    parser.add_argument("--lake", default="data/lake")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args(argv)

    spark = build_session(f"packline-{args.step}-{args.run_date}")
    try:
        if args.step == "stream":
            result = run_stream(spark, args.lake, args.run_date)
        else:
            result = reconcile(spark, args.lake, args.run_date)
    finally:
        spark.stop()
    print(json.dumps(result, indent=2, sort_keys=True, default=str))
    return 0 if result.get("reconciled", True) else 1


if __name__ == "__main__":
    sys.exit(main())
