"""
Check the lakehouse against the source database.

  1. Row counts: Postgres vs silver, per table
  2. Balances:   Postgres accounts.balance_cents vs silver accounts.balance_cents
  3. Ledger:     silver SUM(transactions) per account vs silver balance
  4. Bronze:     unparseable messages (should be 0)
  5. Latency:    end-to-end latency over the last 15 minutes

For an exact result, pause writes first so the pipeline can catch up
(stop the generator, wait ~40 s, run this, start the generator again).

Exit code 1 if any check fails, so this can gate CI or an orchestrator later.
"""

from __future__ import annotations

import sys

from pyspark.sql import functions as F

from common import (SOURCE_JDBC_PASSWORD, SOURCE_JDBC_URL, SOURCE_JDBC_USER, build_spark,
                    setup_logging)
from tables import TABLES


def main() -> int:
    setup_logging()
    spark = build_spark("ledger-verify")

    def source(table: str):
        return spark.read.jdbc(SOURCE_JDBC_URL, f"public.{table}", properties={
            "user": SOURCE_JDBC_USER, "password": SOURCE_JDBC_PASSWORD, "driver": "org.postgresql.Driver"})

    failures = []

    def check(name: str, ok: bool, detail: str) -> None:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
        if not ok:
            failures.append(name)

    print("\n== Row counts (source vs silver)")
    for spec in TABLES:
        src_n = source(spec.name).count()
        lake_n = spark.table(spec.silver_table).count()
        bronze_n = spark.table(spec.bronze_table).count()
        check(spec.name, src_n == lake_n,
              f"source={src_n:,} silver={lake_n:,} (bronze events={bronze_n:,})")

    print("\n== Balances (source vs silver), to the cent")
    src_bal = source("accounts").select("account_id", F.col("balance_cents").alias("src"))
    lake_bal = spark.table("lake.silver.accounts").select("account_id", F.col("balance_cents").alias("lake"))
    diff = (src_bal.join(lake_bal, "account_id", "full_outer")
            .where(~F.col("src").eqNullSafe(F.col("lake"))))
    n = diff.count()
    check("account balances", n == 0, f"{n} mismatched accounts")
    if n:
        diff.show(5)

    print("\n== Ledger integrity inside the lakehouse")
    ledger = (spark.table("lake.silver.transactions")
              .groupBy("account_id").agg(F.sum("amount_cents").alias("ledger")))
    bad = (spark.table("lake.silver.accounts").join(ledger, "account_id", "left")
           .where(F.coalesce("ledger", F.lit(0)) != F.col("balance_cents")))
    n = bad.count()
    check("SUM(transactions) = balance", n == 0, f"{n} accounts disagree")

    transfers = (spark.table("lake.silver.transactions").where("transfer_group IS NOT NULL")
                 .groupBy("transfer_group").agg(F.sum("amount_cents").alias("net"), F.count("*").alias("legs"))
                 .where("net <> 0 OR legs <> 2"))
    n = transfers.count()
    check("transfers net to zero", n == 0, f"{n} unbalanced transfers")

    print("\n== Bronze parse errors")
    for spec in TABLES:
        n = spark.table(spec.bronze_table).where("op IS NULL").count()
        check(f"{spec.name} unparseable", n == 0, f"{n} messages")

    print("\n== End-to-end latency, last 15 min (Postgres commit -> silver committed)")
    lat = spark.sql("""
        SELECT table_name,
               sum(events)                               AS events,
               percentile_approx(max_latency_ms, 0.5)    AS p50_ms,
               percentile_approx(max_latency_ms, 0.95)   AS p95_ms,
               max(max_latency_ms)                       AS worst_ms
        FROM lake.ops.cdc_batches
        WHERE written_at > current_timestamp() - INTERVAL 15 MINUTES
          AND events > snapshot_events
        GROUP BY table_name ORDER BY table_name
    """)
    lat.show(truncate=False)

    print("RESULT:", "ALL CHECKS PASSED" if not failures else f"FAILED: {', '.join(failures)}")
    spark.stop()
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())