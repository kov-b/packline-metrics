# Packline Metrics

Packline is a source-of-truth warehouse for packaging-line and machine OEE.
Spark SQL deduplicates raw events, quarantines invalid rows, and publishes a
machine-hour mart. Redshift DDL, role grants, and an Airflow schedule are the
serving and operations side of the same model.

## Layout

```text
src/packline/          Spark batch job, streaming counts, OEE formula
sql/spark/             Silver, quarantine, and mart SQL
sql/redshift/          Serving DDL, sort and distribution keys, grants
sql/queries/           Facility OEE dashboard query
airflow/dags/          Daily warehouse rebuild
infra/terraform/       Lake, IAM, Redshift Serverless, quarantine alarm
metrics/               Measured benchmark
```

## Quick start

Java 17 and Python 3.12.

```bash
pip install -r requirements.txt
pytest -q
python -m src.packline.spark_warehouse --rows 100000 --metrics metrics/spark-warehouse.json
```

The GitHub Actions definition is `ci/github-actions.yml`. Move it to `.github/workflows/ci.yml` to turn it on.

## Benchmark

On single-node Spark, 2 cores, 101,000 input rows:

- 0 duplicate natural keys left in silver
- 100% of 200 labeled bad rows quarantined
- operator identifiers are not projected into the analyst mart
- transform time 7.943 s to 3.974 s (49.96%)
- reporting query 0.406 s on silver to 0.115 s on the mart (71.77%)

Details are in `docs/warehouse.md` and `metrics/spark-warehouse.json`.
The grain and key choices are in `docs/adr/001-warehouse-grain.md`.
