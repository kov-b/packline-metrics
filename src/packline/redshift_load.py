"""Idempotent load of one run date from the curated lake into Redshift Serverless.

For each mart: create a temp staging table, COPY that run date's Parquet into it,
then MERGE on the mart's natural key. Running the same date twice updates rows in
place instead of duplicating them, which makes late-arriving data and backfills safe.

The statements go through the Redshift Data API as one batch, which runs in a single
transaction, so the temp tables are visible to the MERGE. Without ``--execute`` the
script only prints the SQL.
"""

from __future__ import annotations

import argparse
import sys
import time
from typing import Dict, List, Optional

from src.packline.pipeline import MART_KEYS, SERVING_COLUMNS, mart_dir


def iam_role_clause(iam_role: str) -> str:
    return "IAM_ROLE default" if iam_role == "default" else f"IAM_ROLE '{iam_role}'"


def render_table_sql(table: str, lake: str, run_date: str, iam_role: str = "default") -> List[str]:
    if not lake.startswith("s3://"):
        raise ValueError("Redshift COPY needs an s3:// lake root")
    target = f"mart.{table}"
    stage = f"stage_{table}"
    columns = [name for name, _ in SERVING_COLUMNS[table]]
    keys = MART_KEYS[table]
    updates = ",\n    ".join(f"{c} = s.{c}" for c in columns if c not in keys)
    on = "\n  AND ".join(f"{target}.{k} = s.{k}" for k in keys)
    return [
        f"CREATE TEMP TABLE {stage} (LIKE {target})",
        (
            f"COPY {stage}\nFROM '{mart_dir(lake, table, run_date)}/'\n"
            f"{iam_role_clause(iam_role)}\nFORMAT AS PARQUET"
        ),
        (
            f"MERGE INTO {target}\nUSING {stage} s\nON {on}\n"
            f"WHEN MATCHED THEN UPDATE SET\n    {updates}\n"
            f"WHEN NOT MATCHED THEN INSERT VALUES ({', '.join('s.' + c for c in columns)})"
        ),
    ]


def render_load_sql(lake: str, run_date: str, iam_role: str = "default") -> List[str]:
    statements: List[str] = []
    for table in SERVING_COLUMNS:
        statements.extend(render_table_sql(table, lake, run_date, iam_role))
    return statements


def execute(
    statements: List[str],
    workgroup: str,
    database: str,
    client=None,
    poll_seconds: float = 2.0,
    timeout_seconds: float = 900.0,
) -> Dict:
    if client is None:
        import boto3  # Only needed for a live load.

        client = boto3.client("redshift-data")
    started = time.monotonic()
    response = client.batch_execute_statement(WorkgroupName=workgroup, Database=database, Sqls=statements)
    statement_id = response["Id"]
    while True:
        status = client.describe_statement(Id=statement_id)
        if status["Status"] in {"FINISHED", "FAILED", "ABORTED"}:
            break
        if time.monotonic() - started > timeout_seconds:
            client.cancel_statement(Id=statement_id)
            raise TimeoutError(f"Redshift load {statement_id} did not finish in {timeout_seconds}s")
        time.sleep(poll_seconds)
    if status["Status"] != "FINISHED":
        raise RuntimeError(f"Redshift load {statement_id} {status['Status']}: {status.get('Error')}")
    return {
        "statement_id": statement_id,
        "status": status["Status"],
        "seconds": round(time.monotonic() - started, 3),
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Load one run date into Redshift Serverless with MERGE.")
    parser.add_argument("--lake", required=True, help="s3:// lake root")
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--workgroup", default="")
    parser.add_argument("--database", default="dev")
    parser.add_argument("--iam-role", default="default", help="Role ARN, or 'default' for the namespace default")
    parser.add_argument("--execute", action="store_true", help="Run the SQL; otherwise print it")
    args = parser.parse_args(argv)

    if not args.lake.startswith("s3://"):
        print(f"skipping Redshift load: lake {args.lake!r} is not on S3")
        return 0
    statements = render_load_sql(args.lake, args.run_date, args.iam_role)
    if not args.execute:
        print(";\n\n".join(statements) + ";")
        return 0
    if not args.workgroup:
        print("--execute needs --workgroup", file=sys.stderr)
        return 2
    print(execute(statements, args.workgroup, args.database))
    return 0


if __name__ == "__main__":
    sys.exit(main())
