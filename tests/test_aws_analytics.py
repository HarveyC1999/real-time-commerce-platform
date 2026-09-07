from pathlib import Path

from scripts.aws_analytics import (
    DEFAULT_REGION,
    DEFAULT_WORKGROUP,
    parse_args,
    upload_gold,
)


class FakeAwsCli:
    def __init__(self) -> None:
        self.calls: list[tuple[str, ...]] = []

    def run(self, *arguments: str, capture_output: bool = False):
        self.calls.append(arguments)


def test_upload_gold_syncs_both_datasets(tmp_path: Path) -> None:
    for dataset in ("order_metrics", "order_status_distribution"):
        partition = tmp_path / dataset / "window_date=2026-01-01"
        partition.mkdir(parents=True)
        (partition / "part-00000.parquet").touch()

    aws = FakeAwsCli()
    upload_gold(aws, bucket="example-bucket", gold_path=tmp_path)

    assert len(aws.calls) == 2
    assert aws.calls[0][:4] == (
        "s3",
        "sync",
        str(tmp_path / "order_metrics"),
        "s3://example-bucket/gold/order_metrics/",
    )


def test_parse_args_uses_safe_defaults(monkeypatch) -> None:
    for variable in ("AWS_REGION", "AWS_DEFAULT_REGION", "AWS_PROFILE"):
        monkeypatch.delenv(variable, raising=False)

    args = parse_args(["query"])

    assert args.region == DEFAULT_REGION
    assert args.profile is None
    assert args.workgroup == DEFAULT_WORKGROUP
