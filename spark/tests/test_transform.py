"""
Unit tests for the CDC transformations. Plain local Spark, no Kafka or Iceberg needed.
Run: docker run --rm ledger-spark python -m pytest -q /app/tests
"""

import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

# All timestamps are UTC, in the pipeline and in these assertions.
os.environ["TZ"] = "UTC"
time.tzset()

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

from tables import ACCOUNTS, TRANSACTIONS  # noqa: E402
from transform import KAFKA_SCHEMA, latest_per_key, parse_cdc  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    yield s
    s.stop()


def account(account_id=7, status="OPEN", balance=1000):
    return {"account_id": account_id, "customer_id": 3, "account_type": "CHEQUING", "currency": "CAD",
            "status": status, "balance_cents": balance,
            "opened_at": "2026-12-10T06:00:00.123456Z", "updated_at": "2026-12-10T06:05:00Z"}


def event(op, before, after, lsn, snapshot="false", ts_ms=1_765_350_000_000):
    return {"before": before, "after": after, "op": op, "ts_ms": ts_ms + 50,
            "source": {"ts_ms": ts_ms, "snapshot": snapshot, "txId": 900, "lsn": lsn, "table": "accounts"},
            "transaction": None}


def kafka_rows(topic, messages):
    """messages: list of (key_dict, value_dict_or_raw_string)."""
    rows = []
    for offset, (key, value) in enumerate(messages):
        raw = value if isinstance(value, str) else json.dumps(value)
        rows.append((json.dumps(key).encode(), raw.encode(), topic, 0, offset,
                     datetime(2026, 12, 10, 6, 10), 0))
    return rows


def test_parse_types_and_metadata(spark):
    msgs = [({"account_id": 7}, event("r", None, account(), lsn=100, snapshot="true"))]
    df = parse_cdc(spark.createDataFrame(kafka_rows(ACCOUNTS.topic, msgs), KAFKA_SCHEMA), ACCOUNTS)
    row = df.collect()[0]

    assert row.op == "r" and row.lsn == 100 and row.snapshot == "true" and row.kafka_offset == 0
    assert row.before is None
    assert row.after.balance_cents == 1000
    assert row.after.opened_at == datetime(2026, 12, 10, 6, 0, 0, 123456)  # microseconds kept
    assert row.source_ts == datetime(2025, 12, 10, 7, 0, 0)               # epoch millis -> timestamp
    assert dict(df.dtypes)["after"].startswith("struct<account_id:bigint")


def test_malformed_message_is_kept_not_dropped(spark):
    msgs = [({"account_id": 7}, "{not valid json")]
    df = parse_cdc(spark.createDataFrame(kafka_rows(ACCOUNTS.topic, msgs), KAFKA_SCHEMA), ACCOUNTS)
    row = df.collect()[0]
    assert row.op is None and row.raw_value == "{not valid json"
    assert latest_per_key(df, ACCOUNTS).count() == 0   # but it never reaches silver


def test_latest_per_key_picks_newest_change(spark):
    msgs = [
        ({"account_id": 7}, event("r", None, account(status="OPEN"), lsn=100, snapshot="true")),
        ({"account_id": 7}, event("u", account(status="OPEN"), account(status="FROZEN"), lsn=300)),
        ({"account_id": 7}, event("u", account(status="FROZEN"), account(status="OPEN", balance=0), lsn=200)),
        ({"account_id": 8}, event("c", None, account(account_id=8), lsn=150)),
    ]
    bronze = parse_cdc(spark.createDataFrame(kafka_rows(ACCOUNTS.topic, msgs), KAFKA_SCHEMA), ACCOUNTS)
    rows = {r.account_id: r for r in latest_per_key(bronze, ACCOUNTS).collect()}

    assert len(rows) == 2
    assert rows[7].status == "FROZEN" and rows[7]._lsn == 300   # highest LSN wins, not arrival order
    assert rows[8]._op == "c"


def test_same_lsn_tie_broken_by_offset(spark):
    msgs = [
        ({"account_id": 7}, event("u", None, account(balance=1), lsn=500)),
        ({"account_id": 7}, event("u", None, account(balance=2), lsn=500)),
    ]
    bronze = parse_cdc(spark.createDataFrame(kafka_rows(ACCOUNTS.topic, msgs), KAFKA_SCHEMA), ACCOUNTS)
    assert latest_per_key(bronze, ACCOUNTS).collect()[0].balance_cents == 2


def test_delete_uses_before_image(spark):
    msgs = [
        ({"account_id": 7}, event("c", None, account(), lsn=100)),
        ({"account_id": 7}, event("d", account(), None, lsn=200)),
    ]
    bronze = parse_cdc(spark.createDataFrame(kafka_rows(ACCOUNTS.topic, msgs), KAFKA_SCHEMA), ACCOUNTS)
    row = latest_per_key(bronze, ACCOUNTS).collect()[0]
    assert row._op == "d" and row.account_id == 7


def test_late_transaction_keeps_business_time(spark):
    txn = {"txn_id": "6f1c0b9e-0000-4000-8000-000000000001", "account_id": 7, "txn_type": "WITHDRAWAL",
           "amount_cents": -2500, "merchant": "Corner Coffee", "transfer_group": None, "reversal_of": None,
           "event_time": "2026-12-10T01:00:00Z", "created_at": "2026-12-10T06:00:00Z"}
    msgs = [({"txn_id": txn["txn_id"]}, event("c", None, txn, lsn=100))]
    bronze = parse_cdc(spark.createDataFrame(kafka_rows(TRANSACTIONS.topic, msgs), KAFKA_SCHEMA), TRANSACTIONS)
    row = latest_per_key(bronze, TRANSACTIONS).collect()[0]
    assert row.amount_cents == -2500
    assert (row.created_at - row.event_time).total_seconds() == 5 * 3600