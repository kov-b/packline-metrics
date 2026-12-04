# Packline architecture

```mermaid
flowchart LR
  sources[Packaging and machine events] --> raw[Raw JSONL]
  raw --> silver[Silver deduped events]
  silver --> quarantine[Quarantine]
  silver --> spark[Spark SQL OEE job]
  spark --> fact[fact_machine_hour and fact_line_day]
  fact --> redshift[Redshift serving model]
  stream[Structured streaming counts] --> reconcile[Reconcile to silver]
```

## Layers

- **Raw:** machine telemetry with throughput ticks, defect events, and downtime start/end pairs.
- **Silver:** one row per `event_id` after validation. Operator identifiers are not projected forward.
- **Quarantine:** rows that fail type, timestamp, unit, or key checks.
- **Marts:** machine-hour OEE and line-day throughput. These are the source of truth for reporting.
- **Serving:** Redshift tables use `DISTKEY` and `SORTKEY` choices documented in ADR 001.
  Analysts can select from `mart`. They cannot select from `ops.quarantine_event`.
- **Stream:** a file-source structured stream publishes machine counts for freshness.
  The batch mart stays authoritative.

## Runtime

Local commands use Spark local mode. `infra/terraform/` is the AWS shape: a private lake
bucket, an ETL role, an analyst policy that denies ops and roster prefixes, Redshift
Serverless, and a quarantine-rate alarm.
