#!/usr/bin/env bash
# Run the Packline pipeline for one day on EMR Serverless and save the evidence.
#
#   scripts/emr_run.sh 2026-12-01 10000000
#
# Needs: AWS CLI v2 with credentials, jq, and `terraform apply` done in infra/terraform.
# Writes metrics/emr/<run_date>-<rows>.json with the pipeline summary plus the job's
# billed vCPU-hours, memory GB-hours, and duration from EMR Serverless.
set -euo pipefail

RUN_DATE="${1:?usage: emr_run.sh RUN_DATE ROWS}"
ROWS="${2:?usage: emr_run.sh RUN_DATE ROWS}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TF="terraform -chdir=$ROOT/infra/terraform output -raw"

BUCKET="$($TF lake_bucket)"
APP_ID="$($TF emr_application_id)"
ROLE_ARN="$($TF emr_job_role_arn)"
LAKE="s3://$BUCKET/lake"
CODE="s3://$BUCKET/code"
LOGS="s3://$BUCKET/emr-logs"

python3 "$ROOT/scripts/package_emr.py"
aws s3 cp "$ROOT/dist/packline_code.zip" "$CODE/packline_code.zip"
aws s3 cp "$ROOT/dist/emr_entrypoint.py" "$CODE/emr_entrypoint.py"

JOB_DRIVER=$(jq -n \
  --arg entry "$CODE/emr_entrypoint.py" \
  --arg lake "$LAKE" --arg date "$RUN_DATE" --arg rows "$ROWS" \
  --arg params "--py-files $CODE/packline_code.zip --conf spark.emr-serverless.driverEnv.PACKLINE_SPARK_MASTER=cluster" \
  '{sparkSubmit: {entryPoint: $entry,
    entryPointArguments: ["run-all", "--lake", $lake, "--run-date", $date, "--rows", $rows, "--publish-cloudwatch"],
    sparkSubmitParameters: $params}}')

JOB_ID=$(aws emr-serverless start-job-run \
  --application-id "$APP_ID" \
  --execution-role-arn "$ROLE_ARN" \
  --name "packline-$RUN_DATE-$ROWS" \
  --job-driver "$JOB_DRIVER" \
  --configuration-overrides "{\"monitoringConfiguration\": {\"s3MonitoringConfiguration\": {\"logUri\": \"$LOGS/\"}}}" \
  --query jobRunId --output text)
echo "started job $JOB_ID"

while true; do
  STATE=$(aws emr-serverless get-job-run --application-id "$APP_ID" --job-run-id "$JOB_ID" \
    --query jobRun.state --output text)
  echo "$(date -u +%H:%M:%S) $STATE"
  case "$STATE" in
    SUCCESS) break ;;
    FAILED|CANCELLED) echo "job $JOB_ID $STATE; driver logs under $LOGS/applications/$APP_ID/jobs/$JOB_ID/" >&2; exit 1 ;;
  esac
  sleep 20
done

mkdir -p "$ROOT/metrics/emr"
OUT="$ROOT/metrics/emr/$RUN_DATE-$ROWS.json"
aws s3 cp "$LOGS/applications/$APP_ID/jobs/$JOB_ID/SPARK_DRIVER/stdout.gz" - | gunzip \
  | sed -n '/^{/,/^}/p' > "$ROOT/dist/summary.json"
aws emr-serverless get-job-run --application-id "$APP_ID" --job-run-id "$JOB_ID" \
  --query 'jobRun.{jobRunId: jobRunId, releaseLabel: releaseLabel, totalExecutionDurationSeconds: totalExecutionDurationSeconds, billedResourceUtilization: billedResourceUtilization, totalResourceUtilization: totalResourceUtilization}' \
  > "$ROOT/dist/job.json"
jq -s '{pipeline: .[0], emr_serverless: .[1]}' "$ROOT/dist/summary.json" "$ROOT/dist/job.json" > "$OUT"
echo "wrote $OUT"
