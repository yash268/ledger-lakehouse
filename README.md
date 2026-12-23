# Ledger Lakehouse

A real-time change data capture (CDC) pipeline for a core-banking ledger.

A PostgreSQL database plays the role of a bank's operational system, with customers, accounts and an append-only transaction ledger. A workload generator keeps it busy with realistic activity. Debezium reads PostgreSQL's write-ahead log (WAL) and publishes every committed change to Apache Kafka within about a second, without querying the bank's tables or adding load to them.

The end goal is a lakehouse that stays in sync with the bank and can prove it: Spark will stream the changes into Apache Iceberg tables, and a reconciliation job will compare every balance with the source, to the cent.

**Current status:** Stage 1 (source system and change capture) is complete. Stage 2 (Spark and Iceberg) is in progress.

---

## Contents

- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Getting started](#getting-started)
- [Seeing it work](#seeing-it-work)
- [Data model](#data-model)
- [What a change event looks like](#what-a-change-event-looks-like)
- [Project structure](#project-structure)
- [Configuration](#configuration)
- [Design decisions](#design-decisions)
- [Troubleshooting](#troubleshooting)
- [Roadmap](#roadmap)
- [Lessons learned](#lessons-learned)

---

## Architecture

```
┌────────────┐   writes    ┌──────────────┐   WAL    ┌────────────┐   events   ┌──────────────┐
│ Generator  │ ──────────► │  PostgreSQL  │ ───────► │  Debezium  │ ─────────► │    Kafka     │
│  (Python)  │             │  (the bank)  │          │ (Kafka     │            │ 3 topics,    │
└────────────┘             └──────────────┘          │  Connect)  │            │ 3 partitions │
                                                     └────────────┘            └──────┬───────┘
                                                                                      │
                                                         Stage 2 (in progress)        ▼
                                                  ┌────────────────────────────────────────────┐
                                                  │ Spark Structured Streaming → Apache Iceberg │
                                                  │ bronze (full history) + silver (current)    │
                                                  │ + reconciliation against PostgreSQL         │
                                                  └────────────────────────────────────────────┘
```

**How a change flows through the system**

1. The generator commits a transaction to PostgreSQL. The ledger row and the account balance are updated in the same database transaction, so the source is always consistent.
2. PostgreSQL records the change in its write-ahead log, with a position number (LSN) that only increases.
3. Debezium reads the log through a replication slot, using the read-only `cdc_user`, and turns each change into an event containing the row before and after the change.
4. Kafka stores the event in the topic for that table. Events are keyed by the row's primary key, so all changes to one row stay in order within one partition.
5. Debezium records its position, both in Kafka and in the PostgreSQL replication slot, so it resumes exactly where it stopped after a restart.

---

## Tech stack

| Layer | Technology | Purpose |
|---|---|---|
| Source database | PostgreSQL 16 | Operational ledger with logical replication enabled |
| Workload | Python 3.12, psycopg 3, Faker | Simulates customer activity, including late-arriving events |
| Change capture | Debezium 2.7 on Kafka Connect | Streams row-level changes from the WAL |
| Event log | Apache Kafka 3.8 (KRaft mode) | Durable, ordered storage for change events |
| Monitoring | Kafka UI (kafbat) | Browse topics, messages and connector status |
| Runtime | Docker Compose | Runs the full stack locally with one command |

---

## Getting started

### Prerequisites

- Docker Desktop with **at least 6 GB of memory** allocated (8 GB recommended)
- Git
- About 10 GB of free disk space for images and data

On Windows, Docker Desktop should use the WSL 2 backend.

### Quick start

```bash
git clone https://github.com/YOUR-USERNAME/ledger-lakehouse.git
cd ledger-lakehouse
docker compose up -d
```

The first start downloads the container images and can take a few minutes. When it finishes:

| Service | Address | Role |
|---|---|---|
| PostgreSQL | `localhost:5432`, database `ledger` | The bank's operational database |
| Generator | (no port) | Writes about 5 events per second |
| Kafka | `localhost:29092` from the host, `kafka:9092` from containers | Stores change events |
| Kafka Connect / Debezium | `localhost:8083` | Runs the CDC connector |
| Kafka UI | http://localhost:8080 | Web interface for topics and connectors |

### Verify the pipeline

**1. All services are up**

```bash
docker compose ps
```

`postgres` and `kafka` should report `healthy`; `generator`, `connect` and `kafka-ui` should be running. `connect-init` exits after registering the connector, which is expected.

**2. The connector is running**

```bash
docker compose run --rm --entrypoint curl connect-init -s http://connect:8083/connectors/ledger-cdc/status
```

Both the connector and its task should report `"state":"RUNNING"`.

**3. Topics exist and contain events**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Expected topics: `ledger.public.customers`, `ledger.public.accounts`, `ledger.public.transactions`, plus Kafka Connect's internal `_connect_*` topics.

**4. The source data is consistent**

```bash
docker compose exec -T postgres psql -U postgres -d ledger < scripts/check_source.sql
```

On Windows PowerShell:

```powershell
Get-Content scripts/check_source.sql | docker compose exec -T postgres psql -U postgres -d ledger
```

The balance and transfer checks must both return `0`.

### Stopping and resetting

| Command | Effect |
|---|---|
| `docker compose down` | Stops all services and keeps the data |
| `docker compose up -d` | Starts again; Debezium resumes from its last position |
| `docker compose down -v` | Stops everything and deletes all data for a clean start |

---

## Seeing it work

The clearest demonstration is to change a row and watch the event arrive.

1. Open Kafka UI at http://localhost:8080, then go to **Topics → `ledger.public.accounts` → Messages**.
2. Open a SQL shell:

   ```bash
   docker compose exec postgres psql -U postgres -d ledger
   ```

3. Freeze an account:

   ```sql
   UPDATE accounts SET status = 'FROZEN', updated_at = now() WHERE account_id = 1;
   ```

4. Refresh Kafka UI. The newest message has `"op": "u"`, with `before.status = "OPEN"` and `after.status = "FROZEN"`.

---

## Data model

All money is stored as integer cents. Amounts on the ledger are signed: positive for money in, negative for money out.

**`customers`**

| Column | Type | Notes |
|---|---|---|
| `customer_id` | bigint | Primary key |
| `full_name`, `email` | text | Change over time, which feeds history tracking in Stage 3 |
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

The database enforces these rules itself with check constraints and a unique index, so invalid data is rejected at the source.

**Database roles**

| Role | Can do | Used by |
|---|---|---|
| `ledger_app` | Read, insert and update the three tables | Generator |
| `cdc_user` | Read the tables and stream the WAL; no writes | Debezium |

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
| `source.lsn` | Position in PostgreSQL's log, used downstream to order and de-duplicate changes |
| `source.ts_ms` | When the change was committed in PostgreSQL |

---

## Project structure

```
ledger-lakehouse/
├── docker-compose.yml          # All services, their settings and start-up order
├── postgres/
│   └── init.sql                # Schema, constraints, roles and the CDC publication
├── generator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── generate.py             # Synthetic banking workload
├── connectors/
│   └── ledger-cdc.json         # Debezium connector configuration
├── scripts/
│   ├── register-connector.sh   # Registers the connector with Kafka Connect
│   └── check_source.sql        # Consistency checks on the source database
├── .gitattributes              # Keeps LF line endings for scripts run in containers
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

PowerShell example:

```powershell
$env:GEN_RATE=20; docker compose up -d generator
```

The connector itself is configured in `connectors/ledger-cdc.json`. Topic names follow Debezium's `<topic.prefix>.<schema>.<table>` pattern.

All credentials in this repository are for local containers only and are not used anywhere else.

---

## Design decisions

**Integer cents for money.** Floating-point numbers round, and a ledger cannot be off by a fraction of a cent. Integers also keep change events readable, because Debezium encodes `NUMERIC` columns as raw bytes by default.

**An append-only ledger.** Transactions are never updated or deleted; mistakes are corrected with reversal rows. This mirrors how real ledgers work, keeps a complete audit trail, and gives downstream reconciliation a fixed history to compare against.

**Change data capture over batch extraction.** A nightly copy only sees the state at the moment it runs and misses intermediate changes, such as an account that was frozen and unfrozen within the day. Reading the log captures every committed change, in commit order, and adds no query load to the source.

**Least-privilege access.** The application role cannot read the replication stream, and the CDC role cannot write a single row. The publication is created in advance, so Debezium does not need ownership of the tables.

**Two timestamps on every transaction.** `event_time` records when something happened; `created_at` records when it was written. About 5% of events are deliberately backdated by up to six hours, so the downstream stages have to handle late and out-of-order data correctly.

**Full change envelope.** The events keep Debezium's full `before`/`after` structure and source metadata rather than flattening them. Later stages need the previous values to build history tables and the LSN to order and de-duplicate changes.

**Idempotent setup.** The connector is registered with an HTTP `PUT`, so running the setup again replaces the configuration rather than failing or creating a duplicate.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `docker compose config` reports an unknown property | YAML indentation is off | Services must line up two spaces in under `services:` |
| PostgreSQL says the superuser password is not specified | An old container or an unsaved compose file | `docker compose down -v`, check the file is saved, start again |
| `connect-init` fails with `\r` or `Illegal option` | The shell script has Windows (CRLF) line endings | Save `register-connector.sh` with LF endings, then `docker compose run --rm connect-init` |
| Connector status is `FAILED` | Configuration or connection error | `docker compose logs connect`; the error is near the end |
| A client connects to Kafka but never receives data | It was given an address it cannot reach | Containers use `kafka:9092`; programs on the host use `localhost:29092` |
| Port already allocated | Another program uses the port | Change the host side of the port mapping in `docker-compose.yml` |

---

## Roadmap

| Stage | Scope | Status |
|---|---|---|
| 1. Source and change capture | PostgreSQL ledger, workload generator, Debezium to Kafka, Kafka UI | Complete |
| 2. Lakehouse | Spark Structured Streaming into Iceberg bronze and silver tables on S3-compatible storage; unit tests; reconciliation and latency metrics | In progress |
| 3. Models | dbt with Trino: customer and account history (SCD Type 2), daily balances, rule-based fraud signals tested against labelled cases | Planned |
| 4. Orchestration | Dagster schedules, data contracts, quality checks, Iceberg table maintenance | Planned |
| 5. Cloud | Terraform deployment to AWS (S3, Glue), published documentation, demo video | Planned |

---

## Lessons learned

**YAML indentation is configuration.** A service block pasted two spaces too far in became a setting inside the PostgreSQL service rather than a service of its own. Running `docker compose config -q` before every start now catches these mistakes immediately.

**Line endings matter across operating systems.** A shell script saved on Windows with CRLF endings fails inside a Linux container with confusing errors. Configuring the editor to save LF, and adding `.gitattributes`, prevents it.

**Kafka clients reconnect to the address Kafka advertises.** A client first connects to the bootstrap address, then reconnects to whatever address Kafka returns. Containers and the host need different addresses, which is why Kafka here exposes separate listeners for each.

**Read the actual error before changing things.** A PostgreSQL start-up failure that looked like a configuration problem turned out to be a leftover container from an earlier attempt. Listing all containers with `docker ps -a` found it in seconds.
