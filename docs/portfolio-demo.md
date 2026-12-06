# Portfolio demo: reliable commerce event processing

**Audience:** teams hiring for Python, SQL or ETL integration.  
**Data:** four fixed synthetic deliveries; no customer data or credentials.  
**Run:** Python 3.12+ and SQLite 3.35+. Install the repo once, then run:

```sh
python -m pip install -e .
python -m scripts.portfolio_demo
```

On Windows, use `py` instead of `python` if that's how Python is installed.
The demo creates an in-memory database only. No Docker, cloud account, database
credentials or network service is needed to run it after installation.

## What to show in 90 seconds

| Time | Show | Say |
| --- | --- | --- |
| 0–15 s | `deliveries: 4` | “A source can retry a message, and it can send data we don't want in a report.” |
| 15–35 s | `duplicate_deliveries: 1`, `persisted_events: 2`, `distinct_orders: 1` | “I drop the repeat by event ID, not order ID. The same order still has two valid events: pending and paid.” |
| 35–55 s | `quarantine` → `order_amount` / `greater_than` | “A negative order amount doesn't make it into the report. It stays visible with a reason so someone can investigate.” |
| 55–80 s | `reconciliation_failures: 0`, `negative_control_failures: 1` | “The status counts add up to the event total. If we deliberately remove one paid event from the summary, the same check flags the mismatch.” |
| 80–90 s | [Full architecture](../README.md#architecture) | “This is the small, repeatable proof. The repo also has the full local streaming and analytics path.” |

The numbers count **events**, not sales or unique customers. The sample uses the
same order for the pending and paid events; it doesn't try to reconcile revenue.

## What it executes

- The existing [OrderEvent](../app/models/order_event.py) validation, with demo
  rejects collected in memory.
- The [repository insert](../app/repositories/order_event_repository.py), with
  parameter binding adapted to SQLite. It executes the same
  `ON CONFLICT (event_id) DO NOTHING RETURNING event_id` logic.
- The repo's [dbt reconciliation SQL](../dbt/tests/assert_status_counts_reconcile.sql)
  against a demo summary, substituting only the dbt model reference. It runs once
  on the correct data and again after deliberately altering a status count.

This does **not** launch PostgreSQL, Spark, Redpanda, Airflow or dbt itself. The
demo quarantine is not the Spark quarantine sink, and it does not test watermark
behavior. For the full integration, follow the
[local streaming and analytics walkthrough](../README.md#portfolio-demo).

## 可放在接案提案的簡介

**中文：** 這是我做的訂單資料管線示範：來源重送不會多算，異常金額會被標出原因，
報表的狀態分項也能自動核對是否加總正確。範例使用合成資料，不涉及客戶資訊。

**English:** This portfolio demo shows how I handle duplicate order-event
delivery, keep invalid amounts out of reporting with a reason, and
reconcile status counts against the event total using repeatable synthetic data.
