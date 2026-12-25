# Data model

- [Source tables](#source-tables)
- [Database roles](#database-roles)
- [Change events](#change-events)
- [Lakehouse tables](#lakehouse-tables)
- [Analytics models](#analytics-models)

---

## Source tables

The bank's PostgreSQL database (`ledger`). All money is stored as integer cents. Ledger amounts are signed: positive for money in, negative for money out.

**`customers`**

| Column | Type | Notes |
|---|---|---|
| `customer_id` | bigint | Primary key |
| `full_name`, `email` | text | Change over time |
| `province` | char(2) | Canadian province code |
| `created_at`, `updated_at` | timestamptz | |

**`accounts`**

| Column | Type | Notes |
|---|---|---|
| `account_id` | bigint | Primary key |
| `customer_id` | bigint | References `customers` |
| `account_type` | text | `CHEQUING` or `SAVINGS` |
| `status` | text | `OPEN`, `FROZEN` or `CLOSED` |
| `balance_cents` | bigint | Must never be negative (no overdrafts) |

**`transactions`**: append-only

| Column | Type | Notes |
|---|---|---|
| `txn_id` | uuid | Primary key |
| `account_id` | bigint | References `accounts` |
| `txn_type` | text | `DEPOSIT`, `WITHDRAWAL`, `TRANSFER_IN`, `TRANSFER_OUT`, `FEE`, `REVERSAL` |
| `amount_cents` | bigint | Sign must match the type |
| `transfer_group` | uuid | Links the two legs of a transfer |
| `reversal_of` | uuid | The transaction a reversal cancels; each can be reversed once |
| `event_time` | timestamptz | When it happened in the business |
| `created_at` | timestamptz | When it was written to the database |

The database enforces these rules with check constraints and a unique index, so invalid data is rejected at the source.

---

## Database roles

| Role | Can do | Used by |
|---|---|---|
| `ledger_app` | Read, insert and update the three ledger tables | Generator |
| `cdc_user` | Read the ledger tables and stream the WAL; no writes | Debezium, reconciliation, Trino's `bank` catalog |
| `iceberg` | Owns the `iceberg_catalog` database | Spark and Trino (Iceberg catalog) |

---

## Change events

Debezium publishes one Kafka message per committed row change, to topics named `ledger.public.<table>`. Each message has a key (the row's primary key) and a value (the change). Formatted for readability:

```json
{
  "before": { "account_id": 1, "status": "OPEN", "balance_cents": 125000, "...": "..." },
  "after":  { "account_id": 1, "status": "FROZEN", "balance_cents": 125000, "...": "..." },
  "source": {
    "connector": "postgresql",
    "table": "accounts",
    "snapshot": "false",
    "txId": 2187,
    "lsn": 28734512,
    "ts_ms": 1766695631245
  },
  "op": "u",
  "ts_ms": 1766695631312
}
```

| Field | Meaning |
|---|---|
| `op` | `r` snapshot read, `c` insert, `u` update, `d` delete |
| `before` / `after` | The row before and after the change. `before` is populated for `customers` and `accounts` because they use `REPLICA IDENTITY FULL` |
| `source.lsn` | Position in PostgreSQL's log; used to order and de-duplicate changes |
| `source.ts_ms` | When the change was committed in PostgreSQL; used to measure latency |

---

## Lakehouse tables

All tables are Apache Iceberg (format version 2), in the `lake` catalog, stored in the `warehouse` bucket.

| Table | Contents | Partitioned by | Written by |
|---|---|---|---|
| `lake.bronze.customers_cdc`, `accounts_cdc`, `transactions_cdc` | Every change event, append-only: operation, before and after images, LSN, transaction id, source commit time, Kafka topic, partition and offset, and the raw JSON | Day of Kafka arrival | Spark |
| `lake.silver.customers`, `accounts`, `transactions` | Current state of each source table, kept in sync with MERGE, plus `_op`, `_lsn`, `_kafka_offset` and load time | `transactions` by day of `created_at` | Spark |
| `lake.ops.cdc_batches` | Per batch and table: event count, snapshot events, minimum and maximum latency | — | Spark |
| `lake.analytics.*` | dbt models (below) | — | Trino, via dbt |

Spark and Trino share the catalog, so every table is visible to both engines under the same name.

---

## Analytics models

dbt builds these in `lake.analytics`, through Trino, rebuilding them in full on every run.

| Model | Answers | Built from |
|---|---|---|
| `account_status_history` | When was an account frozen, and for how long? | `bronze.accounts_cdc` |
| `daily_balances` | What was an account's balance at the end of a given day? | `silver.transactions` |
| `account_status_summary` | How many accounts, and how much money, by type and status? | `silver.accounts` |

**`account_status_history`** is a Slowly Changing Dimension (Type 2): one row per period during which an account had a given status. A new version starts only when the status changes; balance-only updates are ignored.

| account_id | version | status | valid_from | valid_to | is_current |
|---|---|---|---|---|---|
| 1 | 1 | OPEN | Dec 1, 09:00 | Dec 21, 12:00 | false |
| 1 | 2 | FROZEN | Dec 21, 12:00 | Dec 22, 08:00 | false |
| 1 | 3 | OPEN | Dec 22, 08:00 | | true |

Version 1 starts when the account was opened. History begins when Debezium took its first snapshot; changes made before then were never captured.

**`daily_balances`** has one row per account per business day, from the account's first transaction to today, including days with no activity:

| Column | Meaning |
|---|---|
| `business_date` | Calendar day in the bank's time zone (America/Toronto) |
| `transactions` | Transactions that happened that day, by `event_time` |
| `net_change_cents` | Money in minus money out that day |
| `closing_balance_cents` | Balance at the end of the day: a running total of daily changes |

Each account's latest closing balance equals its current balance in silver, because both are the sum of all its transactions.
