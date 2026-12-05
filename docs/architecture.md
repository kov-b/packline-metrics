# Packline architecture

```mermaid
flowchart LR
  sources[Packaging and machine events] --> raw[Raw JSON, event_date partition]
  raw --> transform[transform: Spark SQL]
  transform --> silver[Silver: deduped, no operator IDs]
  transform --> quarantine[Quarantine: ops only]
  transform --> staging[Staging marts]
  staging --> gate{Quality gate}
  gate -- pass --> marts[Published marts]
  gate -- fail --> stop[Run stops, alarm]
  marts --> redshift[Redshift Serverless: COPY + MERGE]
  marts --> athena[Athena via Glue Catalog]
  raw --> stream[Structured Streaming: per-minute counts]
  stream --> reconcile[Reconcile with silver]
  silver --> reconcile
```

## Layers

- **Raw:** machine telemetry with throughput ticks, defect events, and downtime start/end
  pairs, partitioned by `event_date`.
- **Silver:** one row per `event_id` after validation. Operator identifiers are not projected forward.
- **Quarantine:** rows that fail type, timestamp, unit, or key checks, under `curated/ops/`.
- **Staging marts:** machine-hour OEE and line-day throughput for one run date, waiting on the gate.
- **Published marts:** the source of truth for reporting, in the exact Redshift column order.
- **Serving:** Redshift tables use the `DISTKEY` and `SORTKEY` choices in ADR 001 and load
  through a staging table and MERGE. Analysts select from `mart`; data scientists from
  `ds.feature_machine_hour`; only ops reads `ops.quarantine_event`. Athena reads the same
  published Parquet through Glue tables with partition projection.
- **Stream:** a watermarked stream counts valid, deduplicated events per machine-minute.
  The batch mart stays authoritative, and `reconcile` reports any per-machine difference.

## Orchestration

`airflow/dags/packline_daily.py` runs `generate_raw → transform → quality_gate →
publish_marts → load_redshift`, plus `transform → stream_counts → reconcile_stream`.
Each task works on the `{{ ds }}` partition. The gate does not retry: a failed check is a
data problem, not a transient error.

## Runtime

Local commands use Spark local mode. On AWS, `scripts/emr_run.sh` submits the same
`pipeline run-all` to EMR Serverless with the lake on S3. `infra/terraform/` defines the
private lake bucket, IAM roles for Redshift COPY and EMR jobs, the analyst S3 policy,
Redshift Serverless, EMR Serverless, the Glue database and tables, an Athena workgroup with
a scan limit, the quarantine-rate alarm with SNS, and an optional budget alert.
