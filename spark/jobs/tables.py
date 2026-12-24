"""
The source tables we replicate, described once and used everywhere:
parsing, table creation, merging and reconciliation all read from here.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql.types import DataType, LongType, StringType, StructField, StructType, TimestampType


@dataclass(frozen=True)
class TableSpec:
    name: str
    key: str
    columns: tuple[tuple[str, DataType], ...]
    # Column used to limit how much of the silver table a MERGE has to scan.
    # Only safe for immutable columns on insert-only tables (see merge_silver).
    prune_col: str | None = None
    silver_partition: str | None = None

    @property
    def topic(self) -> str:
        return f"ledger.public.{self.name}"

    @property
    def bronze_table(self) -> str:
        return f"lake.bronze.{self.name}_cdc"

    @property
    def silver_table(self) -> str:
        return f"lake.silver.{self.name}"

    @property
    def timestamp_cols(self) -> set[str]:
        return {c for c, t in self.columns if isinstance(t, TimestampType)}

    def json_schema(self) -> StructType:
        """How a row looks inside Debezium JSON: timestamps arrive as ISO-8601 strings."""
        return StructType([
            StructField(c, StringType() if isinstance(t, TimestampType) else t)
            for c, t in self.columns
        ])


TS = TimestampType()
LONG = LongType()
STR = StringType()

CUSTOMERS = TableSpec(
    name="customers",
    key="customer_id",
    columns=(
        ("customer_id", LONG), ("full_name", STR), ("email", STR), ("province", STR),
        ("created_at", TS), ("updated_at", TS),
    ),
)

ACCOUNTS = TableSpec(
    name="accounts",
    key="account_id",
    columns=(
        ("account_id", LONG), ("customer_id", LONG), ("account_type", STR), ("currency", STR),
        ("status", STR), ("balance_cents", LONG), ("opened_at", TS), ("updated_at", TS),
    ),
)

TRANSACTIONS = TableSpec(
    name="transactions",
    key="txn_id",
    columns=(
        ("txn_id", STR), ("account_id", LONG), ("txn_type", STR), ("amount_cents", LONG),
        ("merchant", STR), ("transfer_group", STR), ("reversal_of", STR),
        ("event_time", TS), ("created_at", TS),
    ),
    prune_col="created_at",
    silver_partition="created_at",
)

TABLES = (CUSTOMERS, ACCOUNTS, TRANSACTIONS)
BY_TOPIC = {t.topic: t for t in TABLES}