# Ledger Lakehouse

A real-time change data capture (CDC) lakehouse for a core-banking ledger.

A PostgreSQL database plays the role of a bank's operational system, with customers, accounts and an append-only transaction ledger. A workload generator keeps it busy with realistic activity. Debezium reads PostgreSQL's write-ahead log (WAL) and publishes every committed change to Apache Kafka. Spark Structured Streaming then writes those changes into Apache Iceberg tables on S3-compatible storage, keeping both the full history and the current state of every table.

On top of the lakehouse, Trino and dbt build analytics models that the bank's own database cannot answer: the full status history of every account and its end-of-day balance on any day.

A reconciliation job proves the copy is correct: row counts, every account balance and every transfer are compared with the source, to the cent.

Dagster schedules the recurring work: it rebuilds the analytics models every hour and runs Iceberg table maintenance every night, so the lakehouse stays fresh and its small files are compacted.

**Current status:** Stages 1–4 are complete. Stage 5 (presentation and cloud deployment) is next.

---

## Contents

- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Getting started](#getting-started)
- [Reconciliation](#reconciliation)
- [Analytics models](#analytics-models)
- [Orchestration](#orchestration)
- [Seeing it work](#seeing-it-work)
- [Lakehouse tables](#lakehouse-tables)
- [Source data model](#source-data-model)
- [What a change event looks like](#what-a-change-event-looks-like)
- [Project structure](#project-structure)
- [Configuration](#configuration)
- [Design decisions](#design-decisions)
- [Testing](#testing)
- [Troubleshooting](#troubleshooting)
- [Roadmap](#roadmap)
- [Lessons learned](#lessons-learned)

---

## Architecture

```
┌────────────┐  writes  ┌──────────────┐   WAL   ┌────────────┐  events  ┌──────────────┐
│ Generator  │ ───────► │  PostgreSQL  │ ──────► │  Debezium  │ ───────► │    Kafka     │
│  (Python)  │          │  (the bank)  │         │ (Kafka     │          │ 3 topics,    │
└────────────┘          └──────┬───────┘         │  Connect)  │          │ 3 partitions │
                               │                 └────────────┘          └──────┬───────┘
                               │                                                │ every 10 s
                               │                                                ▼
                               │                                   ┌────────────────────────┐
                               │                                   │ Spark Structured       │
                               │                                   │ Streaming              │
                               │                                   └───────────┬────────────┘
                               │                                               │
                               │                     ┌─────────────────────────┴─────────────────┐
                               │                     │ Apache Iceberg on SeaweedFS (S3 API)      │
                               │                     │  bronze:    every change event (history)  │
                               │                     │  silver:    current state of each table   │
                               │                     │  ops:       per-batch counts and latency  │
                               │                     │  analytics: dbt models                    │
                               │                     │ Catalog: JDBC, in its own PostgreSQL DB   │
                               │                     └───────────┬─────────────────▲─────────────┘
                               │                                 │ reads           │ writes models
                               │                                 ▼                 │
                               │   read-only         ┌──────────────────────────────┴──┐
                               ├────────────────────►│ Trino ◄── dbt ◄── Dagster       │
                               │                     └─────────────────────────────────┘
                               │
                               └──────── reconciliation: rows, balances, transfers ────────►
```

**How a change flows through the system**

1. The generator commits a transaction to PostgreSQL. The ledger row and the account balance are updated in the same database transaction, so the source is always consistent.
2. PostgreSQL records the change in its write-ahead log, at a position (LSN) that only increases.
3. Debezium reads the log through a replication slot, as the read-only `cdc_user`, and publishes an event with the row before and after the change.
4. Kafka stores the event in the topic for that table, keyed by the row's primary key, so all changes to one row stay in order within one partition.
5. Every 10 seconds, Spark reads the new events and, for each table, appends them to a **bronze** table and merges the newest change per row into a **silver** table.
6. Spark records its Kafka offsets in a checkpoint. After a restart it replays any unfinished batch, and the bronze and silver writes are designed so a replay changes nothing.
7. dbt sends SQL to Trino, which reads bronze and silver and writes the **analytics** models back to the lakehouse as Iceberg tables.
8. Dagster runs dbt every hour, and every night asks Trino to compact small files and expire old snapshots on the tables Spark writes.

---

## Tech stack

| Layer | Technology | Purpose |
|---|---|---|
| Source database | PostgreSQL 16 | Operational ledger with logical replication enabled |
| Workload | Python 3.12, psycopg 3, Faker | Simulates customer activity, including late-arriving events |
| Change capture | Debezium 2.7 on Kafka Connect | Streams row-level changes from the WAL |
| Event log | Apache Kafka 3.8 (KRaft mode) | Durable, ordered storage for change events |
| Stream processing | Apache Spark 3.5 Structured Streaming (PySpark) | Micro-batches from Kafka into the lakehouse |
| Table format | Apache Iceberg 1.10 | Versioned tables with atomic commits, MERGE and time travel |
| Object storage | SeaweedFS (S3 API) | Stores Iceberg data and metadata files; stand-in for Amazon S3 |
| Catalog | Iceberg JDBC catalog on PostgreSQL | Tracks which tables exist and their current metadata file |
| Query engine | Trino 484 | SQL over the lakehouse and, read-only, the source database |
| Transformation | dbt 1.12 with dbt-trino | Analytics models, documentation and lineage |
| Orchestration | Dagster 1.13 with dagster-dbt | Schedules, run history, asset lineage, Iceberg maintenance |
| Monitoring | Kafka UI (kafbat), Spark UI, Trino UI, Dagster UI | Topics, connector status, streaming progress, queries |
| Testing | pytest | Unit tests for the CDC parsing and ordering logic |
| Runtime | Docker Compose | Runs the full stack locally |

MinIO was the usual local S3 choice, but it stopped publishing free Docker images in October 2025, so this project uses SeaweedFS.

---

## Getting started

### Prerequisites

- Docker Desktop with **at least 6 GB of memory** allocated (8 GB recommended)
- Git
- About 20 GB of free disk space for images and data

On Windows, Docker Desktop should use the WSL 2 backend.

### Quick start

```bash
git clone https://github.com/YOUR-USERNAME/ledger-lakehouse.git
cd ledger-lakehouse
docker compose up -d --build
```

The first start downloads several images and builds the Spark, dbt and Dagster images. Allow 15–20 minutes. Later starts take about a minute.

This starts every service at once, which needs more than 8 GB of memory to run smoothly. On an 8 GB machine, use the [two working modes](#two-working-modes) instead.

| Service | Address | Role |
|---|---|---|
| PostgreSQL | `localhost:5432`, databases `ledger` and `iceberg_catalog` | The bank, and the Iceberg catalog |
| Generator | (no port) | Writes about 5 events per second |
| Kafka | `localhost:29092` from the host, `kafka:9092` from containers | Stores change events |
| Kafka Connect / Debezium | `localhost:8083` | Runs the CDC connector |
| Kafka UI | http://localhost:8080 | Topics, messages and connector status |
| SeaweedFS | `localhost:8333` | S3-compatible storage for the lakehouse |
| Spark streaming job | http://localhost:4040 | Kafka to Iceberg, every 10 seconds |
| Trino | http://localhost:8090 | SQL engine for the lakehouse and the bank (any username, no password) |
| dbt | (command-line tool) | Builds the analytics models; docs site on port 8085 |
| Dagster | http://localhost:3000 | Schedules, run history and asset graph |

### Two working modes

The full stack does not fit comfortably in 8 GB alongside Trino, so the project runs in one of two modes. Data written in streaming mode stays in the lakehouse while modelling mode runs.

| Mode | Running | Use it to |
|---|---|---|
| **Streaming** | PostgreSQL, generator, Kafka, Debezium, SeaweedFS, Spark (and Kafka UI) | Capture changes into bronze and silver |
| **Modelling** | PostgreSQL, SeaweedFS, Trino, Dagster | Build and query the dbt models; run scheduled jobs |

```bash
# Streaming mode
docker compose stop dagster trino
docker compose up -d postgres generator kafka connect connect-init kafka-ui seaweedfs spark-streaming

# Modelling mode
docker compose stop generator connect kafka kafka-ui spark-streaming
docker compose up -d postgres seaweedfs trino dagster
```

A plain `docker compose up -d` starts every service, including Trino and Dagster. That works on a machine with more memory; on 8 GB, name the services as above.

When switching back to streaming mode, Debezium and Spark resume from their saved positions, so no changes are lost.

### Upgrading from a Stage 1 database

PostgreSQL only runs its init scripts on an empty data volume. If your volume was created before Stage 2, create the catalog database once:

```bash
docker compose exec -T postgres psql -U postgres -d ledger < postgres/02-iceberg-catalog.sql
```

On Windows PowerShell:

```powershell
Get-Content postgres/02-iceberg-catalog.sql | docker compose exec -T postgres psql -U postgres -d ledger
```

### Verify the pipeline

In streaming mode:

**1. All services are up**

```bash
docker compose ps
```

`postgres` and `kafka` should report `healthy`; the other services should be running. `connect-init` exits after registering the connector, which is expected.

**2. The connector is running**

```bash
docker compose run --rm --entrypoint curl connect-init -s http://connect:8083/connectors/ledger-cdc/status
```

Both the connector and its task should report `"state":"RUNNING"`.

**3. The streaming job is processing batches**

```bash
docker compose logs -f spark-streaming
```

Expect one line per table per batch, for example:

```
batch 42 transactions    48 events  latency 1180-10950 ms
```

**4. The tables are registered in the catalog**

```bash
docker compose exec postgres psql -U iceberg -d iceberg_catalog -c "SELECT table_namespace, table_name FROM iceberg_tables ORDER BY 1, 2;"
```

Seven tables from the stream (three in `bronze`, three in `silver`, one in `ops`), plus the `analytics` tables once dbt has run.

### Stopping and resetting

| Command | Effect |
|---|---|
| `docker compose down` | Stops all services and keeps the data |
| `docker compose up -d` | Starts everything again; Debezium and Spark resume from their saved positions (on 8 GB, start one mode instead) |
| `docker compose down -v` | Stops everything and deletes all data for a clean start |

Reset everything together. Deleting only the Spark checkpoint volume would restart Spark's batch numbering, and bronze would treat new batches as already committed.

---

## Reconciliation

The reconciliation job compares the lakehouse with the bank. It reads PostgreSQL directly as the read-only `cdc_user`.

| Check | Passes when |
|---|---|
| Row counts | Each silver table has exactly as many rows as its source table |
| Account balances | Every account's balance in silver equals its balance in PostgreSQL, to the cent |
| Ledger integrity | Inside the lakehouse, each account's transactions add up to its stored balance |
| Transfers | Every transfer has exactly two legs that net to zero |
| Parse errors | Bronze contains no unparseable messages |

It also prints p50, p95 and worst-case latency for the last 15 minutes, and exits with code 1 if any check fails.

For an exact comparison, stop new writes, let the stream catch up, then run the check on its own:

```bash
docker compose stop generator
sleep 40                     # PowerShell: Start-Sleep -Seconds 40
docker compose stop spark-streaming kafka-ui
docker compose run --rm --no-deps spark-streaming python /app/jobs/verify.py
docker compose start spark-streaming generator kafka-ui
```

Stopping the streaming job first keeps memory free on an 8 GB machine and guarantees nothing changes during the check. Spark resumes from its checkpoint afterwards.

---

## Analytics models

dbt builds three models in the `lake.analytics` namespace, as Iceberg tables, through Trino. Each run rebuilds them in full.

| Model | Answers | Built from |
|---|---|---|
| `account_status_history` | When was an account frozen, and for how long? | `bronze.accounts_cdc` |
| `daily_balances` | What was an account's balance at the end of a given day? | `silver.transactions` |
| `account_status_summary` | How many accounts, and how much money, by type and status? | `silver.accounts` |

**`account_status_history`** is a Slowly Changing Dimension (Type 2): one row per period during which an account had a given status, with `valid_from`, `valid_to` and `is_current`.

| account_id | version | status | valid_from | valid_to | is_current |
|---|---|---|---|---|---|
| 1 | 1 | OPEN | Dec 1, 09:00 | Dec 21, 12:00 | false |
| 1 | 2 | FROZEN | Dec 21, 12:00 | Dec 22, 08:00 | false |
| 1 | 3 | OPEN | Dec 22, 08:00 | | true |

**`daily_balances`** has one row per account per business day, from the account's first transaction to today, including days with no activity.

### Running dbt

In modelling mode:

```bash
docker compose build dbt                     # first time only
docker compose run --rm dbt debug            # check the connection to Trino
docker compose run --rm dbt run              # build the models
```

dbt runs as a one-off container, not a service: it starts, runs one command and exits. The project folder is mounted into it, so edits to a model take effect on the next run without rebuilding.

### Documentation and lineage

```bash
docker compose run --rm dbt docs generate --static
```

Open `dbt/target/static_index.html` in a browser. It contains every model, source and column description, and the lineage graph from bronze and silver to the analytics models. It is a single file, so it needs no server and can be published as a static page.

---

## Orchestration

Dagster runs the work that happens on a schedule and then stops. The streaming pipeline (Debezium and Spark) runs continuously and restarts itself, so it is not orchestrated.

| Job | Does | Schedule (Toronto time) |
|---|---|---|
| `refresh_analytics` | Builds the dbt models through Trino; each model is a Dagster asset | Every hour, on the hour |
| `lakehouse_maintenance` | Compacts small files and expires old snapshots on the seven tables Spark writes, through Trino | Every night at 2:30 |

### Running it

In modelling mode:

```bash
docker compose build dagster                 # first time only
docker compose up -d dagster
```

Open http://localhost:3000. The asset graph shows the bronze and silver tables flowing into the dbt models. Jobs can be launched from the UI, and both schedules start switched off until they are turned on under **Automation**. Run history, logs and schedule settings are kept in the `dagster_home` volume.

The container runs `dagster dev`, which serves the UI and runs the scheduler in one process. The Dagster code and the dbt project are mounted from the repository, so a change takes effect after **Reload** in the UI.

### Why maintenance is needed

Spark commits every 10 seconds, so each streaming table can receive up to about 8,640 commits a day. Each commit adds small data files and a snapshot. Without maintenance, queries open more and more small files and old snapshots keep their files on disk.

For each streaming table, the maintenance job:

1. records its data file and snapshot counts;
2. runs `ALTER TABLE ... EXECUTE optimize`, rewriting files below 100 MB into larger ones;
3. runs `ALTER TABLE ... EXECUTE expire_snapshots(retention_threshold => '7d')`, removing snapshots older than seven days and files only they referenced;
4. records the counts again and attaches the before-and-after table to the run in Dagster.

### Expected scale

How many files maintenance should find after **four hours** of streaming at the generator's default rate, worked out from how the pipeline writes:

- A 10-second trigger gives 4 × 360 = **1,440 micro-batches**.
- At about 5 events per second, a batch carries roughly 57 transaction rows, 58 account changes and 7 customer changes, so it almost always has data for each table.
- Bronze writes one file per Kafka partition that has data in the batch: up to 3 files per batch, all in the current day's partition.
- The ops table appends one small file per table per batch.
- Silver is updated by MERGE, which rewrites the affected files instead of adding new ones, so its current file count stays small.

| Table | Data files before maintenance (estimate) | After compaction (estimate) |
|---|---|---|
| `bronze.transactions_cdc` | ~4,300 | 1–2 (one per day partition) |
| `bronze.accounts_cdc` | ~4,300 | 1–2 |
| `bronze.customers_cdc` | ~4,000 | 1–2 |
| `ops.cdc_batches` | ~4,300 | 1 |
| `silver.*` | tens | a few |
| **All streaming tables** | **~17,000** | **about 10–15** |


## Seeing it work

**A change arriving in Kafka** (streaming mode)

1. Open Kafka UI at http://localhost:8080, then **Topics → `ledger.public.accounts` → Messages**.
2. Freeze an account:

   ```bash
   docker compose exec postgres psql -U postgres -d ledger -c "UPDATE accounts SET status = 'FROZEN', updated_at = now() WHERE account_id = 1;"
   ```

3. Refresh Kafka UI. The newest message has `"op": "u"`, with `before.status = "OPEN"` and `after.status = "FROZEN"`.

**The same change in the lakehouse** (streaming mode)

Open an interactive Spark session with the Iceberg catalog configured:

```bash
docker compose exec spark-streaming python -i /app/jobs/shell.py
```

```python
sql("SELECT account_id, status, _lsn FROM lake.silver.accounts WHERE account_id = 1").show()
sql("SELECT op, before.status, after.status, lsn FROM lake.bronze.accounts_cdc WHERE after.account_id = 1 ORDER BY lsn").show()
sql("SELECT committed_at, operation, summary['cdc.batch-id'] FROM lake.bronze.accounts_cdc.snapshots ORDER BY committed_at DESC LIMIT 5").show(truncate=False)
```

Silver shows the account's current status; bronze shows every change it went through; the snapshots table shows Iceberg's commit history, one commit per batch.

**The account's history in the analytics model** (modelling mode, after `dbt run`)

```bash
docker compose exec trino trino --execute "SELECT version, status, valid_from, valid_to, is_current FROM lake.analytics.account_status_history WHERE account_id = 1 ORDER BY version"
```

**The lakehouse and the bank in one query** (modelling mode)

```bash
docker compose exec trino trino --execute "SELECT (SELECT count(*) FROM bank.public.accounts) AS in_bank, (SELECT count(*) FROM lake.silver.accounts) AS in_lakehouse"
```

For an interactive SQL prompt, run `docker compose exec trino trino`.

---

## Lakehouse tables

| Table | Contents | Partitioned by |
|---|---|---|
| `lake.bronze.customers_cdc`, `accounts_cdc`, `transactions_cdc` | Every change event, append-only: operation, before and after images, LSN, transaction id, source commit time, Kafka topic, partition and offset, and the raw JSON | Day of Kafka arrival |
| `lake.silver.customers`, `accounts`, `transactions` | Current state of each source table, kept in sync with MERGE, plus `_op`, `_lsn`, `_kafka_offset` and load time | `transactions` by day of `created_at` |
| `lake.ops.cdc_batches` | Per batch and table: event count, snapshot events, minimum and maximum latency | — |
| `lake.analytics.*` | dbt models: account status history, daily balances, account status summary | — |

Spark writes bronze, silver and ops; Trino, driven by dbt, writes analytics. Both use the same catalog, so every table is visible to both engines under the same name.

---

## Source data model

All money is stored as integer cents. Ledger amounts are signed: positive for money in, negative for money out.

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

**Database roles**

| Role | Can do | Used by |
|---|---|---|
| `ledger_app` | Read, insert and update the three ledger tables | Generator |
| `cdc_user` | Read the ledger tables and stream the WAL; no writes | Debezium, reconciliation, Trino's `bank` catalog |
| `iceberg` | Owns the `iceberg_catalog` database | Spark and Trino (Iceberg catalog) |

---

## What a change event looks like

Each Kafka message has a key (the row's primary key) and a value (the change). Formatted for readability:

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

## Project structure

```
ledger-lakehouse/
├── docker-compose.yml              # All services, settings and start-up order
├── postgres/
│   ├── init.sql                    # Ledger schema, constraints, roles, CDC publication
│   └── 02-iceberg-catalog.sql      # Catalog database and its owner role
├── generator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── generate.py                 # Synthetic banking workload
├── connectors/
│   └── ledger-cdc.json             # Debezium connector configuration
├── seaweedfs/
│   └── s3config.json               # S3 credentials for the lakehouse storage
├── spark/
│   ├── Dockerfile                  # Python, Java, Spark, and pre-downloaded jars
│   ├── requirements.txt
│   ├── jobs/
│   │   ├── common.py               # Spark session, Iceberg catalog and S3 settings
│   │   ├── tables.py               # The three source tables, described once
│   │   ├── transform.py            # Kafka message → bronze row → newest row per key
│   │   ├── cdc_stream.py           # The streaming job: bronze append, silver MERGE, metrics
│   │   ├── verify.py               # Reconciliation against PostgreSQL
│   │   ├── shell.py                # Interactive session for querying the lakehouse
│   │   └── prefetch.py             # Downloads jars at image build time
│   └── tests/
│       └── test_transform.py       # Unit tests for parsing and ordering
├── trino/
│   └── catalog/
│       ├── lake.properties         # Iceberg tables: same JDBC catalog and S3 storage as Spark
│       └── bank.properties         # The source database, read-only
├── dbt/
│   ├── Dockerfile                  # dbt-core and the Trino adapter
│   ├── requirements.txt
│   ├── dbt_project.yml             # Project settings: every model is a table
│   ├── profiles.yml                # Connection to Trino
│   └── models/
│       ├── sources.yml             # Bronze, silver and bank tables dbt reads
│       ├── schema.yml              # Model and column descriptions
│       ├── history/
│       │   └── account_status_history.sql
│       └── marts/
│           ├── daily_balances.sql
│           └── account_status_summary.sql
├── orchestration/
│   ├── Dockerfile                  # Dagster, dagster-dbt, dbt and the Trino client
│   ├── requirements.txt
│   ├── dagster.yaml                # Instance settings (telemetry off)
│   └── ledger_orchestration/
│       └── definitions.py          # dbt assets, maintenance job, schedules
├── scripts/
│   ├── register-connector.sh       # Registers the connector with Kafka Connect
│   └── check_source.sql            # Consistency checks on the source database
├── .gitattributes                  # Keeps LF line endings for scripts run in containers
└── .gitignore
```

---

## Configuration

These environment variables can be set before `docker compose up`:

| Variable | Default | Effect |
|---|---|---|
| `GEN_RATE` | `5` | Events per second written by the generator |
| `GEN_LATE_RATIO` | `0.05` | Share of events with a backdated `event_time` |
| `POSTGRES_PORT` | `5432` | Host port for PostgreSQL, if 5432 is already in use |
| `TRIGGER_INTERVAL` | `10 seconds` | How often Spark starts a micro-batch |
| `SPARK_DRIVER_MEMORY` | `1g` | Memory for the Spark driver |

PowerShell example:

```powershell
$env:GEN_RATE=20; docker compose up -d generator
```

Storage and catalog settings (endpoint, bucket, keys, JDBC URL) are passed to the Spark container in `docker-compose.yml` and read in `spark/jobs/common.py`, and set for Trino in `trino/catalog/lake.properties`. Moving to AWS S3 and Glue is a configuration change, not a code change.

Trino's container is capped at 1 GB of memory (`mem_limit` in `docker-compose.yml`). Its image sizes the Java heap as a share of the container's limit, so without a cap it would claim most of Docker's memory.

All credentials in this repository are for local containers only and are not used anywhere else.

---

## Design decisions

### Source and change capture

**Integer cents for money.** Floating-point numbers round, and a ledger cannot be off by a fraction of a cent. Integers also keep change events readable, because Debezium encodes `NUMERIC` columns as raw bytes by default.

**An append-only ledger.** Transactions are never updated or deleted; mistakes are corrected with reversal rows. This mirrors real ledgers, keeps a complete audit trail, and gives reconciliation a fixed history to compare against.

**Change data capture over batch extraction.** A nightly copy only sees the state at the moment it runs and misses intermediate changes, such as an account frozen and unfrozen within the day. Reading the log captures every committed change, in commit order, with no query load on the source.

**Least-privilege access.** The application role cannot read the replication stream, the CDC role cannot write a single row, and the catalog lives in its own database with its own owner.

**Two timestamps on every transaction.** `event_time` records when something happened; `created_at` records when it was written. About 5% of events are deliberately backdated by up to six hours, so downstream stages have to handle late data correctly.

### Lakehouse

**Bronze and silver from one Kafka read.** Each micro-batch is parsed once, appended to bronze for full history, and merged into silver for current state.

**Exactly-once results from at-least-once delivery.** Debezium can deliver an event twice, and Spark replays an unfinished batch after a crash. Two guards make that harmless:
- Bronze tags each Iceberg commit with its Spark batch id (`cdc.batch-id` in the snapshot summary) and skips a batch that is already committed.
- Silver only applies a change whose LSN is newer than the row it holds, so replaying a MERGE changes nothing.

**Ordering by log position, not arrival time.** Within a batch, the newest change per key wins by LSN, then Kafka offset. PostgreSQL's row locks mean two transactions cannot change the same row at once, so per-row LSN order is commit order. Late-arriving events keep their real `event_time` but never overwrite newer state.

**Nothing dropped silently.** A message that fails to parse stays in bronze with its raw JSON and `op = NULL`; reconciliation reports it. The Kafka source uses `failOnDataLoss=true`, so the job stops rather than skipping money movements if offsets disappear.

**A cheaper MERGE on the ledger.** `silver.transactions` is partitioned by day of `created_at`, and its MERGE only scans partitions from the batch's earliest `created_at` minus one day. This is safe because ledger rows never change after they are written.

**Schemas defined once.** `tables.py` describes each source table. Iceberg tables are created from the transformation output itself, so table schemas and code cannot drift apart.

**A portable catalog.** Iceberg's JDBC catalog runs in PostgreSQL locally. On AWS the same tables would use Glue, with configuration changes only.

**A self-contained Spark image.** The Dockerfile pins Spark, Iceberg and the Kafka and PostgreSQL drivers, and downloads the jars at build time. Containers start without network access to package repositories, and the same image can run anywhere.

### Analytics

**Two engines, one catalog.** Spark is good at long-running streaming writes; Trino is good at fast interactive SQL. Both use the same Iceberg catalog and storage, so a table Spark writes is immediately readable in Trino under the same name, and dbt's models are readable in Spark.

**History from bronze, not silver.** Silver only holds each row's current state. The status history is rebuilt from bronze, which kept every change, so it can answer questions about any point in time.

**History tracks status, not every update.** Every transaction also updates its account's balance, so most account changes are balance-only. A new history version starts only when the status changes; without this filter, each account would have hundreds of identical OPEN rows.

**Business days in the bank's time zone.** Daily balances group transactions by `event_time` converted to `America/Toronto`, so a purchase at 9 p.m. Toronto time counts on that day, not the next UTC day, and a late-arriving transaction lands on the day it happened.

**Full rebuilds over incremental models.** Each dbt run rebuilds its tables from scratch. At this data size that is fast, always correct, and handles late events without extra logic. At larger sizes the next step would be incremental models that recompute only the last few days.

**The source is queryable, read-only, from the same engine.** Trino's `bank` catalog connects to PostgreSQL as `cdc_user`, so the lakehouse and the bank can be compared in a single SQL query without any write access to the source.

### Orchestration

**Orchestrate scheduled work, not the stream.** Debezium and Spark are long-running services with their own checkpoints and restart policies. Dagster owns the jobs that start, finish and need a record of success or failure.

**dbt models as assets.** dagster-dbt reads dbt's manifest and turns every model into an asset, with the sources it reads as upstream assets. The lineage in Dagster matches dbt's, and each run shows which models were built.

**Maintenance through Trino, not Spark.** Trino can compact files and expire snapshots with SQL, so the nightly job needs no second Spark session. On an 8 GB machine that keeps the maintenance job within the memory modelling mode already uses.

**A seven-day snapshot retention.** Trino rejects retentions below its catalog minimum, seven days by default, and the longer window has a second purpose here: the bronze writer reads recent snapshot summaries to recognise a batch it already committed. Expiring those snapshots too aggressively could let a replay after a crash append a batch twice.

**Measurements recorded with every run.** The maintenance job attaches file and snapshot counts before and after each table's maintenance to the run, so its effect is visible in Dagster rather than assumed.

**One process on one machine.** `dagster dev` runs the UI and the scheduler together. A production deployment would separate them and use a Postgres instance for Dagster's run storage; for a single laptop, one process is simpler and lighter.

---

## Testing

Unit tests cover the CDC parsing and ordering logic with hand-built Debezium messages. They need no Kafka, storage or catalog.

```bash
docker build -t ledger-spark ./spark
docker run --rm ledger-spark python -m pytest -q /app/tests
```

| Test | Checks that |
|---|---|
| `test_parse_types_and_metadata` | Fields, types, LSN and snapshot flag are read correctly, with microseconds kept |
| `test_malformed_message_is_kept_not_dropped` | Broken JSON stays in bronze with its raw text and never reaches silver |
| `test_latest_per_key_picks_newest_change` | Out-of-order changes resolve to the highest LSN |
| `test_same_lsn_tie_broken_by_offset` | Equal LSNs resolve to the later Kafka offset |
| `test_delete_uses_before_image` | Deletes are recognised and keep their key |
| `test_late_transaction_keeps_business_time` | A late transaction keeps its original business time |

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `docker compose config` reports an unknown property | YAML indentation is off | Services must line up two spaces in under `services:` |
| PostgreSQL says the superuser password is not specified | An old container or an unsaved compose file | `docker compose down -v`, check the file is saved, start again |
| `connect-init` fails with `\r` or `Illegal option` | The shell script has Windows (CRLF) line endings | Save `register-connector.sh` with LF endings, then `docker compose run --rm connect-init` |
| Connector status is `FAILED` | Configuration or connection error | `docker compose logs connect`; the error is near the end |
| A client connects to Kafka but never receives data | It was given an address it cannot reach | Containers use `kafka:9092`; programs on the host use `localhost:29092` |
| Spark fails with an error about `iceberg_catalog` | The catalog database does not exist | Run `postgres/02-iceberg-catalog.sql` once (see Upgrading from a Stage 1 database) |
| Spark cannot reach object storage | SeaweedFS is not running | `docker compose ps seaweedfs` and `docker compose logs seaweedfs` |
| A Spark command stops with no error message | The process was killed for using too much memory | Run one Spark session at a time; see [Reconciliation](#reconciliation) |
| Trino is killed or never becomes healthy | Not enough memory | Switch to modelling mode so the streaming services are stopped |
| Trino finds no tables in `lake` | Catalog name mismatch | `trino/catalog/lake.properties` must say `iceberg.jdbc-catalog.catalog-name=lake`, Spark's catalog name |
| `dbt debug` reports that `git` is missing | The dbt image has no Git | The Dockerfile installs it; rebuild with `docker compose build dbt` |
| Dagster shows a code location error | A Python error in `definitions.py`, or the dbt manifest could not be built | Click the error in the UI for details; fix it and click **Reload** |
| The maintenance job fails with a commit conflict | Spark was writing the same table | Run maintenance with the stream stopped (modelling mode) |
| The dbt docs page stays on its loading screen | A data file failed to load from the docs server | Use `dbt docs generate --static` and open `dbt/target/static_index.html` directly |
| Port already allocated | Another program uses the port | Change the host side of the port mapping in `docker-compose.yml` |

---

## Roadmap

| Stage | Scope | Status |
|---|---|---|
| 1. Source and change capture | PostgreSQL ledger, workload generator, Debezium to Kafka, Kafka UI | Complete |
| 2. Lakehouse | Spark Structured Streaming into Iceberg bronze and silver tables on S3-compatible storage; unit tests; reconciliation and latency metrics | Complete |
| 3. Models | Trino over the lakehouse and the source; dbt models for account status history (SCD Type 2) and daily balances; documentation and lineage | Complete |
| 4. Orchestration | Dagster: hourly dbt refresh, nightly Iceberg compaction and snapshot expiry, run history and asset lineage | Complete |
| 5. Cloud and presentation | Published project page and documentation, demo video; optional Terraform deployment to AWS (S3, Glue) | Next |

---

## Lessons learned

**YAML indentation is configuration.** A service block pasted two spaces too far in became a setting inside the PostgreSQL service rather than a service of its own. Running `docker compose config -q` before every start now catches these mistakes immediately.

**Line endings matter across operating systems.** A shell script saved on Windows with CRLF endings fails inside a Linux container with confusing errors. Configuring the editor to save LF, and adding `.gitattributes`, prevents it.

**Kafka clients reconnect to the address Kafka advertises.** A client first connects to the bootstrap address, then reconnects to whatever address Kafka returns. Containers and the host need different addresses, which is why Kafka here exposes separate listeners for each.

**Read the actual error before changing things.** A PostgreSQL start-up failure that looked like a configuration problem turned out to be a leftover container from an earlier attempt. Listing all containers with `docker ps -a` found it in seconds.

**A process that stops without an error was probably killed.** The reconciliation job stopped silently because a second Spark session alongside the streaming job pushed Docker past its 8 GB limit. Pausing the stream and running the check on its own fixed it, and made the comparison exact, since nothing changes while it runs.

**Memory is a design constraint.** On an 8 GB machine, the streaming stack and Trino cannot all run at once. Splitting the work into a streaming mode and a modelling mode kept every component, and capping Trino's container memory stopped its Java heap from sizing itself against the whole machine.

**Streaming writes need housekeeping.** A 10-second trigger is good for freshness but leaves a trail of small files and snapshots behind. Compaction and snapshot expiry are part of running a streaming lakehouse, not an optional extra.

**Retention settings interact with correctness.** Expiring snapshots looks like pure cleanup, but the bronze writer relies on recent snapshot summaries to skip replayed batches. Choosing the retention meant checking what else reads that history.

**Check documentation against the version you run.** Trino's native S3 setting is `fs.s3.enabled` in current releases, while many guides online use an older name. Pinning the image version and reading that version's documentation avoided a configuration that would have failed silently.