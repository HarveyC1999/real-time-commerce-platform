from scripts.portfolio_demo import run_demo


def test_portfolio_demo_is_repeatable():
    report = run_demo()
    assert report == run_demo()
    assert report["deliveries"] == 4
    assert report["inserted_events"] == report["persisted_events"] == 2
    assert report["duplicate_deliveries"] == report["distinct_orders"] == 1
    assert report["status_counts"] == {
        "pending": 1, "paid": 1, "processing": 0, "completed": 0, "cancelled": 0
    }
    assert [row["reasons"] for row in report["quarantine"]] == [
        [{"field": "order_amount", "rule": "greater_than"}]
    ]
    assert report["reconciliation_failures"] == 0
    assert report["negative_control_failures"] == 1
