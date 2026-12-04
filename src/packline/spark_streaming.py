"""File-source structured stream for near-real-time machine counts.

The batch warehouse remains the source of truth. This stream produces a
minute-agnostic machine count that a nightly reconciliation can compare
to silver.
"""

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType


STREAM_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("machine_id", StringType()),
    ]
)


def run_machine_counts(spark: SparkSession, input_dir: Path, output_dir: Path) -> int:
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
