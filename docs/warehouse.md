# Packline warehouse

Packline turns packaging-line and machine events into the source-of-truth marts
used for OEE and throughput reporting.

## What runs

1. Spark SQL deduplicates on `event_id` and quarantines unknown event types,
   bad timestamps, negative units, and missing keys.
2. Downtime start/end pairs become seconds of downtime per machine-hour.
3. `fact_machine_hour` stores availability, performance, quality, and OEE.
4. `fact_line_day` stores daily throughput and defect counts.
5. Redshift DDL in `sql/redshift/` is the serving copy of those tables, including
   distribution style, sort keys, and role grants.
6. `airflow/dags/packline_daily.py` schedules the Spark warehouse rebuild.
7. `infra/terraform/` sketches the lake bucket, analyst deny policy, Redshift Serverless
   workgroup, and a quarantine-rate alarm.

## OEE

For each machine-hour, with a planned window of 3600 seconds:

- Availability = run seconds / planned seconds
- Performance = min(ideal cycle seconds * total units / run seconds, 1)
- Quality = good units / total units
- OEE = availability * performance * quality

`dim_machine` holds the ideal cycle time (1.5s for `M-01`, 2.0s for `M-02`).

## How to reproduce the benchmark

Use Java 17 and Python 3.12.

```bash
pip install -r requirements.txt
python -m src.packline.spark_warehouse --rows 100000 --metrics metrics/spark-warehouse.json
pytest -q
```

Measured output is written to `metrics/spark-warehouse.json`.
The run below is single-node Spark local mode with 2 cores and 101,000 input rows
(99,800 good event ids, 1,000 injected duplicate copies, 200 invalid rows).

| Check | Result |
| --- | --- |
| Duplicate natural keys left in silver | 0 |
| Quarantine recall on labeled bad rows | 1.0 |
| Operator identifier projected into the mart | no |
| Baseline transform | 7.943 s |
| Optimized transform (adaptive execution, broadcast, partitioned Parquet) | 3.974 s |
| Transform runtime reduction | 49.96% |
| Recompute OEE from silver | 0.406 s |
| Aggregate the machine-hour mart | 0.115 s |
| Mart query reduction | 71.77% |
| Baseline and optimized unit checksums | match (951,002) |
