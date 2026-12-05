# Packline Metrics

[![ci](https://github.com/kov-b/packline-metrics/actions/workflows/ci.yml/badge.svg)](https://github.com/kov-b/packline-metrics/actions/workflows/ci.yml)

Packline is a source-of-truth warehouse for packaging-line and machine OEE, built on
synthetic data. Spark SQL deduplicates raw machine events, quarantines invalid rows,
and builds machine-hour and line-day marts. A quality gate decides whether a day's marts
are published; Redshift Serverless, Athena, and a data-science feature view serve them.

```text
raw events ─► transform ─► staging marts ─► quality gate ─► published marts ─┬─► Redshift (COPY + MERGE)
  (JSON)        │                                                            └─► Athena (Glue Catalog)
                ├─► silver (deduped, no operator IDs)
                ├─► quarantine (ops only)
                └─► stream: per-minute counts ─► reconcile with silver
```

## What it does

- **Write-audit-publish.** `transform` writes candidate marts to `staging/`; `gate` checks
  quarantine rate, duplicate keys, empty marts, operator identifiers, and labeled bad rows;
  `publish` promotes the marts only after the gate passes.
- **Idempotent by run date.** Every step overwrites exactly one `run_date` partition, and
  the Redshift load MERGEs on natural keys, so retries and backfills are safe.
- **Batch and streaming.** A Structured Streaming job dedupes within a watermark and counts
  events per machine-minute; `reconcile` checks it against batch silver.
- **Governed serving.** Redshift distribution and sort keys follow the dashboard access path.
  Role grants keep analysts on the marts, data scientists on a feature view, and quarantine
  data with ops. The S3 analyst policy denies silver, ops, and raw prefixes.
- **Orchestrated and alerting.** An Airflow DAG runs one task per step with retries and a
  quarantine-rate gate. The gate can publish `QuarantineRate` to a CloudWatch alarm.
- **Infrastructure as code.** Terraform defines the S3 lake, IAM, Redshift Serverless,
  EMR Serverless, Glue Catalog tables with partition projection, an Athena workgroup, the
  alarm with SNS, and a budget alert.

## Layout

```text
src/packline/pipeline.py         generate, transform, gate, publish (run-all)
src/packline/spark_streaming.py  windowed stream and reconciliation
src/packline/redshift_load.py    staging COPY + MERGE through the Redshift Data API
src/packline/spark_warehouse.py  Spark session, SQL loader, optimization benchmark
sql/spark/                       silver, quarantine, and mart SQL
sql/redshift/                    serving DDL, sort and distribution keys, grants
airflow/dags/                    daily DAG
infra/terraform/                 AWS stack
scripts/                         EMR Serverless packaging and submit
docs/                            data dictionary, AWS runbook, architecture, ADR
metrics/                         committed evidence from measured runs
```

## Quick start

Java 17 and Python 3.12.

```bash
pip install -r requirements.txt
pytest -q

python -m src.packline.pipeline run-all --lake data/lake --run-date 2026-12-01 --rows 1000000
python -m src.packline.spark_streaming stream --lake data/lake --run-date 2026-12-01
python -m src.packline.spark_streaming reconcile --lake data/lake --run-date 2026-12-01
```

To run on AWS (EMR Serverless, Athena, Redshift Serverless), follow `docs/aws-runbook.md`.

## Measured results

All runs are single-node Spark local mode with 2 cores, on synthetic data.

**Pipeline, 1,010,000 raw rows** (`metrics/pipeline-local-1m.json`, `metrics/reconcile-local-1m.json`):

| Check | Result |
| --- | --- |
| Duplicate keys left in silver | 0 (10,000 injected duplicate copies) |
| Labeled bad rows quarantined | 2,000 of 2,000 |
| Quality gate | passed, quarantine rate 0.2% |
| Transform (raw to silver, quarantine, marts) | 18.6 s |
| Stream vs. silver reconciliation | 998,000 = 998,000, 0 mismatched machines |

**Optimization benchmark, 101,000 raw rows** (`metrics/spark-warehouse.json`):

| Check | Result |
| --- | --- |
| Baseline transform | 7.943 s |
| Optimized transform (adaptive execution, broadcast joins, partitioned Parquet) | 3.974 s (−50%) |
| Recompute OEE from silver vs. read the mart | 0.406 s vs. 0.115 s (−72%) |
| Baseline and optimized unit checksums | match (951,002) |

AWS runs are not committed yet; `scripts/emr_run.sh` writes them to `metrics/emr/`.

## Docs

- `docs/data-dictionary.md`: tables, grain, keys, consumers, and access
- `docs/aws-runbook.md`: deploy, run on EMR Serverless, query, load Redshift, tear down
- `docs/warehouse.md`: OEE formula and benchmark method
- `docs/adr/001-warehouse-grain.md`: grain and key choices
