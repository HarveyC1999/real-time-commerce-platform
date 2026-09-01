from pathlib import Path

from scripts.aws_analytics import (
    DEFAULT_REGION,
    _table_input,
    parse_args,
)


def test_table_input_matches_spark_partition_layout() -> None:
    table = _table_input(
        bucket="example-bucket",
        table_name="order_metrics",
    )

    assert table["StorageDescriptor"]["Location"] == (
        "s3://example-bucket/gold/order_metrics/"
    )
    assert table["PartitionKeys"] == [
        {"Name": "window_date", "Type": "string"}
    ]
    assert table["Parameters"]["storage.location.template"] == (
        "s3://example-bucket/gold/order_metrics/window_date=${window_date}/"
    )


def test_order_metrics_glue_types_match_parquet_schema() -> None:
    table = _table_input(
        bucket="example-bucket",
        table_name="order_metrics",
    )
    columns = {
        column["Name"]: column["Type"]
        for column in table["StorageDescriptor"]["Columns"]
    }

    assert columns["revenue"] == "decimal(22,2)"
    assert columns["average_order_value"] == "decimal(16,6)"
    assert columns["order_event_count"] == "bigint"


def test_parse_args_uses_safe_defaults(monkeypatch) -> None:
    for variable in ("AWS_REGION", "AWS_DEFAULT_REGION", "AWS_PROFILE"):
        monkeypatch.delenv(variable, raising=False)

    args = parse_args(["upload", "--bucket", "example-bucket"])

    assert args.region == DEFAULT_REGION
    assert args.profile is None
    assert args.gold_path == Path("lakehouse/gold")
