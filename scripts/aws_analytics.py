from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import time
from pathlib import Path

DEFAULT_REGION = "ap-northeast-1"
DEFAULT_DATABASE = "commerce_analytics"
DEFAULT_WORKGROUP = "commerce-analytics"
GOLD_DATASETS = ("order_metrics", "order_status_distribution")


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
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [*self.base_command, *arguments],
            check=True,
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
    for dataset in GOLD_DATASETS:
        source = gold_path / dataset
        parquet_files = list(source.rglob("part-*.parquet"))
        if not parquet_files:
            raise RuntimeError(f"No Gold Parquet files found in {source}.")

        destination = f"s3://{bucket}/gold/{dataset}/"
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


def query_gold(aws: AwsCli, *, database: str, workgroup: str) -> None:
    query = (
        "SELECT 'order_metrics' AS dataset, COUNT(*) AS row_count "
        f"FROM {database}.order_metrics "
        "UNION ALL "
        "SELECT 'order_status_distribution' AS dataset, COUNT(*) AS row_count "
        f"FROM {database}.order_status_distribution"
    )
    result = aws.run(
        "athena",
        "start-query-execution",
        "--query-string",
        query,
        "--work-group",
        workgroup,
        "--output",
        "json",
        capture_output=True,
    )
    query_id = json.loads(result.stdout)["QueryExecutionId"]

    for _ in range(60):
        result = aws.run(
            "athena",
            "get-query-execution",
            "--query-execution-id",
            query_id,
            "--output",
            "json",
            capture_output=True,
        )
        status = json.loads(result.stdout)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            aws.run(
                "athena",
                "get-query-results",
                "--query-execution-id",
                query_id,
                "--output",
                "table",
            )
            return
        if status["State"] in {"FAILED", "CANCELLED"}:
            reason = status.get("StateChangeReason", "No reason returned.")
            raise RuntimeError(f"Athena query failed: {reason}")
        time.sleep(1)

    raise TimeoutError(f"Athena query did not finish within 60 seconds: {query_id}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Upload and query local Gold commerce analytics on AWS."
    )
    parser.add_argument("command", choices=["verify", "upload", "query"])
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
    parser.add_argument("--gold-path", type=Path, default=Path("lakehouse/gold"))
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
    aws = AwsCli(region=args.region, profile=args.profile)

    if args.command == "verify":
        verify_identity(aws)
    elif args.command == "upload":
        if not args.bucket:
            raise RuntimeError("Provide --bucket or set AWS_S3_BUCKET.")
        upload_gold(aws, bucket=args.bucket, gold_path=args.gold_path)
    else:
        query_gold(aws, database=args.database, workgroup=args.workgroup)


if __name__ == "__main__":
    main()
