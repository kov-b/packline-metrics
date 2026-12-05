# Running Packline on AWS

Everything here is optional; the tests and local runs need no AWS account. Follow the
steps in order and delete the stack at the end. Results go in `metrics/emr/` and are
committed as evidence, the same way the local benchmark is.

## 0. Before you start

- AWS CLI v2 configured for your account, `jq`, Terraform 1.5 or newer, Java 17, Python 3.12.
- Set `alert_email` so the budget alert and the quarantine alarm can reach you.
  The budget defaults to 20 USD a month and emails at 80% of it.
- Check current EMR Serverless, Redshift Serverless, and Athena pricing for your region.
  EMR is capped by `emr_max_vcpu` and stops five minutes after the last job; Redshift
  Serverless bills while queries run, with a minimum per query.

```bash
cd infra/terraform
terraform init
terraform apply -var alert_email=you@example.com
```

Confirm the SNS subscription email that AWS sends.

## 1. Run the pipeline on EMR Serverless

```bash
scripts/emr_run.sh 2026-12-01 10000000    # 10M rows; try 1M first
```

The script packages `src/` and the Spark SQL into `dist/packline_code.zip`, submits
`run-all` with `--publish-cloudwatch`, waits, and writes
`metrics/emr/2026-12-01-10000000.json` with the pipeline summary plus EMR's billed
vCPU-hours, memory GB-hours, and duration.

If the job fails, the driver log is under
`s3://<lake bucket>/emr-logs/applications/<app id>/jobs/<job id>/SPARK_DRIVER/`.

## 2. Query the published marts in Athena

The Glue tables use partition projection, so a new `run_date` is queryable as soon as
`publish` writes it.

```sql
SELECT facility_id, ROUND(AVG(oee), 4) AS avg_oee, SUM(total_units) AS units
FROM packline.fact_machine_hour
WHERE run_date = '2026-12-01'
GROUP BY facility_id;
```

Run it in the `packline` workgroup, which caps each query at 1 GB scanned.

## 3. Load Redshift Serverless

Create the schemas, tables, and roles once in the Query Editor v2 (connected to the
`packline-warehouse` workgroup, database `dev`): run `sql/redshift/001_warehouse.sql`, then
`002_grants.sql`. Then load the day:

```bash
LAKE="s3://$(terraform -chdir=infra/terraform output -raw lake_bucket)/lake"
python -m src.packline.redshift_load --lake "$LAKE" --run-date 2026-12-01            # print SQL
python -m src.packline.redshift_load --lake "$LAKE" --run-date 2026-12-01 \
  --workgroup packline-warehouse --execute                                            # COPY + MERGE
```

Run the second command twice and check that the row count in `mart.fact_machine_hour`
does not change; that is the MERGE idempotency check. Time `sql/queries/oee_by_facility.sql`
in the Query Editor and note it in `metrics/emr/`.

## 4. Check the alarm

The gate published `QuarantineRate` to CloudWatch (namespace `Packline/ETL`). The
`packline-quarantine-rate` alarm should be in OK state. To see it fire, run the gate with a
threshold the data breaks and publish the metric:

```bash
python -m src.packline.pipeline gate --lake "$LAKE" --run-date 2026-12-01 \
  --max-quarantine-rate 0.0 --publish-cloudwatch
```

That only fails the local gate. To trip the alarm itself, publish a value above 0.05 with
`aws cloudwatch put-metric-data`.

## 5. Tear down

```bash
cd infra/terraform
terraform destroy -var alert_email=you@example.com
```

The lake bucket has `force_destroy` set, so this removes its contents too. Copy anything
you want to keep (`metrics/emr/` is already in the repository) before destroying.

## What to record for the README and resume

- Rows, EMR duration, billed vCPU-hours and memory GB-hours, and the cost from your bill.
- The MERGE rerun check (row count unchanged).
- Athena and Redshift query times for the facility OEE query.
Only quote numbers that are in a committed metrics file.
