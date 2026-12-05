# Packline warehouse

Packline turns packaging-line and machine events into the source-of-truth marts
used for OEE and throughput reporting.

## What runs

1. `pipeline generate` writes a day of synthetic raw events with duplicates and labeled bad rows.
2. `pipeline transform` deduplicates on `event_id` and quarantines unknown event types,
   bad timestamps, negative units, and missing keys, then builds candidate marts:
   downtime start/end pairs become seconds of downtime per machine-hour,
   `fact_machine_hour` stores availability, performance, quality, and OEE, and
   `fact_line_day` stores daily throughput and defect counts.
3. `pipeline gate` checks the run's metrics and stops the run if any check fails.
4. `pipeline publish` promotes the candidate marts to `curated/marts/`.
5. `redshift_load` copies the published marts into a staging table and MERGEs them into the
   Redshift serving tables defined in `sql/redshift/`.
6. `spark_streaming stream` and `reconcile` check streamed counts against silver.
7. `airflow/dags/packline_daily.py` schedules all of it; `infra/terraform/` defines the AWS stack.

## OEE

For each machine-hour, with a planned window of 3600 seconds:

- Availability = run seconds / planned seconds
- Performance = min(ideal cycle seconds * total units / run seconds, 1)
- Quality = good units / total units
- OEE = availability * performance * quality

`dim_machine` holds the ideal cycle time (1.5s for `M-01`, 2.0s for `M-02`).

## How to reproduce the optimization benchmark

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
