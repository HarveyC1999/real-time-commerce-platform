from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any

DEFAULT_REGION = "ap-northeast-1"
DEFAULT_DATABASE = "commerce_analytics"
DEFAULT_WORKGROUP = "primary"

PARQUET_INPUT_FORMAT = (
    "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
)
PARQUET_OUTPUT_FORMAT = (
    "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
)
PARQUET_SERDE = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"

TABLE_COLUMNS = {
    "order_metrics": [
        {"Name": "window_start", "Type": "timestamp"},
        {"Name": "window_end", "Type": "timestamp"},
        {"Name": "currency", "Type": "string"},
        {"Name": "order_event_count", "Type": "bigint"},
        {"Name": "created_order_count", "Type": "bigint"},
        {"Name": "completed_order_count", "Type": "bigint"},
        {"Name": "revenue", "Type": "decimal(22,2)"},
        {"Name": "average_order_value", "Type": "decimal(16,6)"},
        {"Name": "aggregated_at", "Type": "timestamp"},
    ],
    "order_status_distribution": [
        {"Name": "window_start", "Type": "timestamp"},
        {"Name": "window_end", "Type": "timestamp"},
        {"Name": "currency", "Type": "string"},
        {"Name": "order_status", "Type": "string"},
        {"Name": "status_event_count", "Type": "bigint"},
        {"Name": "aggregated_at", "Type": "timestamp"},
    ],
}


def _table_input(*, bucket: str, table_name: str) -> dict[str, Any]:
    location = f"s3://{bucket}/gold/{table_name}/"
    return {
        "Name": table_name,
        "Description": "Gold commerce aggregates produced by Spark.",
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {
            "classification": "parquet",
            "projection.enabled": "true",
            "projection.window_date.type": "date",
            "projection.window_date.format": "yyyy-MM-dd",
            "projection.window_date.range": "2020-01-01,NOW",
            "projection.window_date.interval": "1",
            "projection.window_date.interval.unit": "DAYS",
            "storage.location.template": f"{location}window_date=${{window_date}}/",
        },
        "StorageDescriptor": {
            "Columns": TABLE_COLUMNS[table_name],
            "Location": location,
            "InputFormat": PARQUET_INPUT_FORMAT,
            "OutputFormat": PARQUET_OUTPUT_FORMAT,
            "SerdeInfo": {
                "SerializationLibrary": PARQUET_SERDE,
                "Parameters": {"serialization.format": "1"},
            },
        },
        "PartitionKeys": [{"Name": "window_date", "Type": "string"}],
    }


class AwsCli:
    def __init__(self, *, region: str, profile: str | None) -> None:
        executable = shutil.which("aws")
        if executable is None:
            raise RuntimeError("AWS CLI is not installed or not available on PATH.")

        self.base_command = [executable]
        if profile:
            self.base_command.extend(["--profile", profile])
        self.base_command.extend(["--region", region])

    def run(
        self,
        *arguments: str,
        capture_output: bool = False,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [*self.base_command, *arguments],
            check=check,
            capture_output=capture_output,
            text=True,
        )


def verify_identity(aws: AwsCli) -> None:
    result = aws.run(
        "sts",
        "get-caller-identity",
        "--output",
        "json",
        capture_output=True,
    )
    identity = json.loads(result.stdout)
    print(f"AWS account: {identity['Account']}")
    print(f"AWS principal: {identity['Arn']}")


def upload_gold(aws: AwsCli, *, bucket: str, gold_path: Path) -> None:
    for table_name in TABLE_COLUMNS:
        source = gold_path / table_name
        parquet_files = list(source.rglob("part-*.parquet"))
        if not parquet_files:
            raise RuntimeError(f"No Gold Parquet files found in {source}.")

        destination = f"s3://{bucket}/gold/{table_name}/"
        aws.run(
            "s3",
            "sync",
            str(source),
            destination,
            "--exclude",
            "*",
            "--include",
            "*.parquet",
            "--only-show-errors",
        )
        print(f"Uploaded {len(parquet_files)} file(s) to {destination}")


def _resource_exists(
    aws: AwsCli,
    *arguments: str,
) -> bool:
    result = aws.run(*arguments, capture_output=True, check=False)
    if result.returncode == 0:
        return True
    if "EntityNotFoundException" in result.stderr:
        return False
    raise RuntimeError(result.stderr.strip())


def configure_catalog(aws: AwsCli, *, bucket: str, database: str) -> None:
    database_exists = _resource_exists(
        aws,
        "glue",
        "get-database",
        "--name",
        database,
    )
    if not database_exists:
        database_input = json.dumps(
            {
                "Name": database,
                "Description": "Real-time commerce Gold analytics.",
            }
        )
        aws.run(
            "glue",
            "create-database",
            "--database-input",
            database_input,
        )
        print(f"Created Glue database {database}.")

    for table_name in TABLE_COLUMNS:
        table_input = json.dumps(
            _table_input(bucket=bucket, table_name=table_name)
        )
        table_exists = _resource_exists(
            aws,
            "glue",
            "get-table",
            "--database-name",
            database,
            "--name",
            table_name,
        )
        operation = "update-table" if table_exists else "create-table"
        aws.run(
            "glue",
            operation,
            "--database-name",
            database,
            "--table-input",
            table_input,
        )
        action = "Updated" if table_exists else "Created"
        print(f"{action} Glue table {database}.{table_name}.")


def query_gold(
    aws: AwsCli,
    *,
    bucket: str,
    database: str,
    workgroup: str,
) -> None:
    query = (
        "SELECT 'order_metrics' AS dataset, COUNT(*) AS row_count "
        f"FROM {database}.order_metrics "
        "UNION ALL "
        "SELECT 'order_status_distribution' AS dataset, COUNT(*) AS row_count "
        f"FROM {database}.order_status_distribution"
    )
    start = aws.run(
        "athena",
        "start-query-execution",
        "--query-string",
        query,
        "--work-group",
        workgroup,
        "--result-configuration",
        f"OutputLocation=s3://{bucket}/athena-results/",
        "--output",
        "json",
        capture_output=True,
    )
    query_id = json.loads(start.stdout)["QueryExecutionId"]

    for _ in range(60):
        status_result = aws.run(
            "athena",
            "get-query-execution",
            "--query-execution-id",
            query_id,
            "--output",
            "json",
            capture_output=True,
        )
        status = json.loads(status_result.stdout)["QueryExecution"]["Status"]
        state = status["State"]
        if state == "SUCCEEDED":
            aws.run(
                "athena",
                "get-query-results",
                "--query-execution-id",
                query_id,
                "--output",
                "table",
            )
            return
        if state in {"FAILED", "CANCELLED"}:
            reason = status.get("StateChangeReason", "No reason returned.")
            raise RuntimeError(f"Athena query {state.lower()}: {reason}")
        time.sleep(1)

    raise TimeoutError(f"Athena query did not finish within 60 seconds: {query_id}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Upload and query local Gold commerce analytics on AWS."
    )
    parser.add_argument(
        "command",
        choices=["verify", "upload", "catalog", "query"],
    )
    parser.add_argument("--bucket", default=os.getenv("AWS_S3_BUCKET"))
    parser.add_argument(
        "--region",
        default=(
            os.getenv("AWS_REGION")
            or os.getenv("AWS_DEFAULT_REGION")
            or DEFAULT_REGION
        ),
    )
    parser.add_argument("--profile", default=os.getenv("AWS_PROFILE"))
    parser.add_argument("--database", default=DEFAULT_DATABASE)
    parser.add_argument("--workgroup", default=DEFAULT_WORKGROUP)
    parser.add_argument(
        "--gold-path",
        type=Path,
        default=Path("lakehouse/gold"),
    )
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
    aws = AwsCli(region=args.region, profile=args.profile)

    if args.command == "verify":
        verify_identity(aws)
        return
    if not args.bucket:
        raise RuntimeError("Provide --bucket or set AWS_S3_BUCKET.")
    if args.command == "upload":
        upload_gold(aws, bucket=args.bucket, gold_path=args.gold_path)
    elif args.command == "catalog":
        configure_catalog(aws, bucket=args.bucket, database=args.database)
    else:
        query_gold(
            aws,
            bucket=args.bucket,
            database=args.database,
            workgroup=args.workgroup,
        )


if __name__ == "__main__":
    main()
