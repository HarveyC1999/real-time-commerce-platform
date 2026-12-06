"""Show three isolated reliability checks using fixed synthetic commerce events."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

from pydantic import ValidationError

from app.config import Settings
from app.models.order_event import OrderEvent, OrderStatus
from app.repositories.order_event_repository import OrderEventRepository

ROOT = Path(__file__).resolve().parents[1]
STATUSES = {
    OrderStatus.PENDING: "pending_event_count",
    OrderStatus.PAID: "paid_event_count",
    OrderStatus.PROCESSING: "processing_event_count",
    OrderStatus.COMPLETED: "completed_status_event_count",
    OrderStatus.CANCELLED: "cancelled_event_count",
}
RECONCILIATION = ROOT / "dbt/tests/assert_status_counts_reconcile.sql"


class DemoCursor:
    """Adapt psycopg placeholders and UUID binding for the demo only."""

    def __init__(self, db: sqlite3.Connection) -> None:
        self.cursor = db.cursor()

    def execute(self, query: str, params: tuple[object, ...]) -> object:
        def adapt(value: object) -> object:
            if isinstance(value, (UUID, Decimal)):
                return str(value)
            if isinstance(value, datetime):
                return value.isoformat()
            return value

        bound = tuple(map(adapt, params))
        return self.cursor.execute(query.replace("%s", "?"), bound)

    def fetchone(self) -> tuple[object, ...] | None:
        return self.cursor.fetchone()


class DemoConnection:
    def __init__(self, db: sqlite3.Connection) -> None:
        self.db = db

    def cursor(self) -> DemoCursor:
        return DemoCursor(self.db)

    def commit(self) -> None:
        self.db.commit()

    def rollback(self) -> None:
        self.db.rollback()

    def close(self) -> None:
        self.db.close()


def sample_events() -> list[dict[str, Any]]:
    created = {
        "event_id": str(UUID(int=1)),
        "event_type": "order_created",
        "order_id": str(UUID(int=101)),
        "customer_id": str(UUID(int=201)),
        "order_status": "pending",
        "order_amount": "19.00",
        "currency": "USD",
        "event_time": "2026-01-01T00:02:00Z",
    }
    paid = {
        **created,
        "event_id": str(UUID(int=2)),
        "event_type": "order_updated",
        "order_status": "paid",
        "event_time": "2026-01-01T00:05:00Z",
    }
    invalid = {
        **created,
        "event_id": str(UUID(int=3)),
        "order_id": str(UUID(int=102)),
        "order_amount": "-2.00",
    }
    return [created, dict(created), paid, invalid]


def run_demo() -> dict[str, Any]:
    with closing(sqlite3.connect(":memory:")) as db:
        return _run(db)


def _run(db: sqlite3.Connection) -> dict[str, Any]:
    db.execute("""
        create table order_events (
            event_id text primary key,
            event_type text not null,
            event_version integer not null,
            order_id text not null,
            customer_id text not null,
            order_status text not null,
            order_amount text not null,
            event_time text not null,
            raw_event text not null
        )
    """)
    repository = OrderEventRepository(
        settings=Settings(_env_file=None), connection=DemoConnection(db)
    )
    rows = sample_events()
    inserted = duplicates = 0
    quarantine = []
    for raw in rows:
        try:
            event = OrderEvent.model_validate(raw)
        except ValidationError as error:
            quarantine.append({
                "event_id": raw["event_id"],
                "reasons": [
                    {"field": ".".join(map(str, item["loc"])), "rule": item["type"]}
                    for item in error.errors()
                ],
            })
        else:
            if repository.insert(event):
                inserted += 1
            else:
                duplicates += 1

    counts = dict(db.execute(
        "select order_status, count(*) from order_events group by order_status"
    ))
    persisted, orders = db.execute(
        "select count(*), count(distinct order_id) from order_events"
    ).fetchone()
    db.execute("""
        create table demo_hourly_metrics (
            order_event_count integer,
            pending_event_count integer,
            paid_event_count integer,
            processing_event_count integer,
            completed_status_event_count integer,
            cancelled_event_count integer
        )
    """)
    db.execute(
        "insert into demo_hourly_metrics values (?, ?, ?, ?, ?, ?)",
        (persisted, *(counts.get(status, 0) for status in STATUSES)),
    )
    # Execute the repository's real dbt assertion with only its model ref resolved.
    sql = RECONCILIATION.read_text(encoding="utf-8").replace(
        "{{ ref('fct_hourly_commerce_metrics') }}", "demo_hourly_metrics"
    )
    failures = len(db.execute(sql).fetchall())
    db.execute("update demo_hourly_metrics set paid_event_count = 0")
    negative_control = len(db.execute(sql).fetchall())
    return {
        "deliveries": len(rows),
        "inserted_events": inserted,
        "duplicate_deliveries": duplicates,
        "persisted_events": persisted,
        "distinct_orders": orders,
        "status_counts": {status.value: counts.get(status, 0) for status in STATUSES},
        "quarantine": quarantine,
        "reconciliation_failures": failures,
        "negative_control_failures": negative_control,
    }


def main() -> None:
    report = run_demo()
    print(json.dumps(report, indent=2))
    if (
        report["deliveries"] != 4
        or report["inserted_events"] != 2
        or report["persisted_events"] != 2
        or report["distinct_orders"] != 1
        or report["duplicate_deliveries"] != 1
        or len(report["quarantine"]) != 1
        or report["reconciliation_failures"] != 0
        or report["negative_control_failures"] != 1
    ):
        raise SystemExit("Demo checks did not produce the expected evidence.")


if __name__ == "__main__":
    main()
