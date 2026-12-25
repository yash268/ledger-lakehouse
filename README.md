# Ledger Lakehouse

**Every change in a bank's ledger, streamed into a lakehouse within seconds and checked to the cent.**

A fake bank runs in PostgreSQL. Debezium reads its write-ahead log and streams every committed change through Kafka. Spark writes those changes into Apache Iceberg tables, keeping both the full history and the current state. Trino and dbt build analytics on top, Dagster keeps it all running on schedule, and a reconciliation job proves the lakehouse matches the bank.

Everything runs locally with Docker Compose.

**Status:** Stages 1–4 complete (capture, lakehouse, models, orchestration). Stage 5 (presentation and cloud) is next.

---

## How it works

```mermaid
flowchart LR
    subgraph SRC["1 · The bank"]
        GEN["Generator<br/>fake customers"] -->|writes| PG[("PostgreSQL<br/>ledger")]
    end

    subgraph CDC["2 · Change capture"]
        DBZ["Debezium<br/>reads the WAL"] --> KAFKA[["Kafka<br/>3 topics"]]
    end

    subgraph LAKE["3 · Lakehouse: Apache Iceberg on S3 storage"]
        SPARK["Spark<br/>every 10 s"] --> BRONZE[("Bronze<br/>every change")]
        SPARK --> SILVER[("Silver<br/>current state")]
    end

    subgraph ANALYTICS["4 · Analytics"]
        TRINO["Trino<br/>SQL engine"] --> MODELS[("dbt models<br/>history, daily balances")]
    end

    DAGSTER["Dagster<br/>hourly dbt · nightly cleanup"]

    PG -->|WAL| DBZ
    KAFKA --> SPARK
    BRONZE --> TRINO
    SILVER --> TRINO
    DAGSTER -.-> TRINO
    SILVER -.->|reconciled to the cent| PG
```

### Follow one coffee purchase

1. **The customer pays.** The generator spends $4.50 at a coffee shop. PostgreSQL saves the transaction and lowers the balance in one database transaction, so both happen or neither does.
2. **The log notes it.** PostgreSQL writes the change to its write-ahead log at a position (LSN) that only ever increases.
3. **Debezium copies it out.** It streams the log as a read-only user and publishes an event with the row before and after the change.
4. **Kafka holds it in order.** The event is keyed by the row's primary key, so every change to one row stays in order.
5. **Spark collects a batch.** Every 10 seconds it appends all new events to **bronze** (full history) and merges the newest change per row into **silver** (current state).
6. **Analytics are rebuilt.** Every hour, Dagster runs dbt through Trino to rebuild the account status history and end-of-day balances.
7. **The lakehouse is tidied.** Every night, Dagster compacts the small files that streaming leaves behind and expires old snapshots.
8. **The copy is checked.** Reconciliation compares row counts, every balance and every transfer with the bank.

---

## Highlights

- **Exactly-once results from at-least-once delivery.** A replayed batch after a crash changes nothing: bronze skips batches it already committed, and silver only applies changes newer than what it holds.
- **Ordered by the database's log, not arrival time.** Late or repeated events can never overwrite newer data.
- **Proven, not assumed.** Reconciliation checks the lakehouse against the bank: every row, every balance to the cent, every transfer.
- **History the bank itself can't answer.** When was an account frozen, and for how long? What was its balance on any past day?
- **Built to run, not just to demo.** Scheduled refreshes, nightly Iceberg compaction, least-privilege database roles and unit-tested CDC logic.

---

## Tech stack

| Layer | Technology |
|---|---|
| Source database | PostgreSQL 16 |
| Change capture | Debezium 2.7, Kafka 3.8 (KRaft) |
| Stream processing | Spark 3.5 Structured Streaming (PySpark) |
| Lakehouse | Apache Iceberg 1.10 on SeaweedFS (S3 API), JDBC catalog |
| Query and modelling | Trino 484, dbt 1.12 |
| Orchestration | Dagster 1.13 |
| Testing | pytest |
| Runtime | Docker Compose |

---

## Quick start

**Needs:** Docker Desktop with 8 GB of memory, Git, about 20 GB of disk. On Windows, use the WSL 2 backend.

```bash
git clone https://github.com/YOUR-USERNAME/ledger-lakehouse.git
cd ledger-lakehouse
```

On an 8 GB machine, run one of two modes at a time. Data captured in streaming mode stays in the lakehouse while you work in modelling mode.

**Streaming mode:** capture changes into the lakehouse.

```bash
docker compose stop dagster trino
docker compose up -d --build postgres generator kafka connect connect-init kafka-ui seaweedfs spark-streaming
```

**Modelling mode:** build analytics and run scheduled jobs.

```bash
docker compose stop generator connect kafka kafka-ui spark-streaming
docker compose up -d --build postgres seaweedfs trino dagster
```

The first build takes 15–20 minutes. With more memory, `docker compose up -d --build` starts everything at once.

| Open | To see |
|---|---|
| http://localhost:8080 | Kafka UI: topics, change events, connector status |
| http://localhost:4040 | Spark UI: the streaming job's progress |
| http://localhost:8090 | Trino UI: queries (any username) |
| http://localhost:3000 | Dagster: asset graph, schedules, run history |

**Prove the lakehouse matches the bank** (from streaming mode):

```bash
docker compose stop generator
sleep 40                                   # PowerShell: Start-Sleep -Seconds 40
docker compose stop spark-streaming kafka-ui
docker compose run --rm --no-deps spark-streaming python /app/jobs/verify.py
```

It ends with `RESULT: ALL CHECKS PASSED` when every row, balance and transfer matches. Start streaming mode again afterwards; Spark resumes from its checkpoint.

More commands, including dbt, Dagster and interactive queries, are in [docs/operations.md](docs/operations.md).

---

## Results

- **Reconciliation:** all checks pass. Silver matches the bank in row counts for every table, every account balance to the cent and every transfer, with no unparseable messages.
- **Unit tests:** 6 tests cover CDC parsing, out-of-order events, deletes, malformed messages and late data.
- **Table maintenance:** at a 10-second trigger, four hours of streaming produces roughly 17,000 small data files (an estimate from the write pattern). Nightly compaction brings this down to about one file per partition, and each run records its real before-and-after counts in Dagster.

---

## Repository layout

```
ledger-lakehouse/
├── docker-compose.yml                  # every service, its settings and start-up order
├── README.md
├── .gitattributes                      # keeps LF line endings for scripts run in containers
├── .gitignore
│
├── postgres/
│   ├── init.sql                        # bank schema, constraints, roles, CDC publication
│   └── 02-iceberg-catalog.sql          # Iceberg catalog database and its owner role
│
├── generator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── generate.py                     # synthetic banking workload
│
├── connectors/
│   └── ledger-cdc.json                 # Debezium connector configuration
│
├── scripts/
│   ├── register-connector.sh           # registers the connector with Kafka Connect
│   └── check_source.sql                # consistency checks on the bank's database
│
├── seaweedfs/
│   └── s3config.json                   # S3 credentials for lakehouse storage
│
├── spark/
│   ├── Dockerfile                      # Python, Java, Spark and pre-downloaded jars
│   ├── requirements.txt
│   ├── jobs/
│   │   ├── common.py                   # Spark session, Iceberg catalog and S3 settings
│   │   ├── tables.py                   # the three source tables, described once
│   │   ├── transform.py                # Kafka message → bronze row → newest row per key
│   │   ├── cdc_stream.py               # streaming job: bronze append, silver MERGE, metrics
│   │   ├── verify.py                   # reconciliation against the bank
│   │   ├── shell.py                    # interactive session for querying the lakehouse
│   │   └── prefetch.py                 # downloads jars when the image is built
│   └── tests/
│       └── test_transform.py           # unit tests for parsing and ordering
│
├── trino/
│   └── catalog/
│       ├── lake.properties             # Iceberg tables: same catalog and storage as Spark
│       └── bank.properties             # the bank's database, read-only
│
├── dbt/
│   ├── Dockerfile                      # dbt-core and the Trino adapter
│   ├── requirements.txt
│   ├── dbt_project.yml                 # project settings: every model is a table
│   ├── profiles.yml                    # connection to Trino
│   └── models/
│       ├── sources.yml                 # bronze, silver and bank tables dbt reads
│       ├── schema.yml                  # model and column descriptions
│       ├── history/
│       │   └── account_status_history.sql
│       └── marts/
│           ├── daily_balances.sql
│           └── account_status_summary.sql
│
├── orchestration/
│   ├── Dockerfile                      # Dagster, dagster-dbt, dbt and the Trino client
│   ├── requirements.txt
│   ├── dagster.yaml                    # instance settings (telemetry off)
│   └── ledger_orchestration/
│       ├── __init__.py
│       └── definitions.py              # dbt assets, maintenance job, schedules
│
└── docs/
    ├── operations.md                   # running, checking and maintaining the pipeline
    ├── data-model.md                   # tables, roles, events and models
    ├── design-decisions.md             # why each part is built the way it is
    └── troubleshooting.md              # common problems and fixes
```

---

## Documentation

| Document | Covers |
|---|---|
| [Operations](docs/operations.md) | Modes, verification, reconciliation, dbt, Dagster, table maintenance, configuration, tests |
| [Data model](docs/data-model.md) | Source tables, database roles, change events, lakehouse tables, analytics models |
| [Design decisions](docs/design-decisions.md) | Why each part is built the way it is |
| [Troubleshooting](docs/troubleshooting.md) | Common problems and fixes |

---

## Roadmap

| Stage | Scope | Status |
|---|---|---|
| 1. Change capture | PostgreSQL ledger, workload generator, Debezium to Kafka | Complete |
| 2. Lakehouse | Spark to Iceberg bronze and silver, reconciliation, unit tests | Complete |
| 3. Models | Trino, dbt account status history (SCD Type 2) and daily balances | Complete |
| 4. Orchestration | Dagster: hourly dbt refresh, nightly Iceberg maintenance | Complete |
| 5. Presentation and cloud | Project page, docs site, demo video; optional AWS deployment with Terraform | Next |

---

## Lessons learned

- **Memory is a design constraint.** On 8 GB, the streaming stack and Trino can't all run at once, so the project runs in two modes, and Trino's container memory is capped.
- **A process that stops without an error was probably killed.** A second Spark session pushed Docker past its memory limit; running reconciliation on its own fixed it.
- **Streaming writes need housekeeping.** A 10-second trigger leaves a trail of small files and snapshots, so compaction is part of running the pipeline.
- **Check documentation against the version you run.** Settings get renamed between releases; pinning versions and reading that version's docs avoided silent misconfiguration.
- **Small things break containers.** YAML indentation and Windows line endings each caused a failure; `docker compose config -q` and `.gitattributes` now catch them.

All credentials in this repository are for local containers only.