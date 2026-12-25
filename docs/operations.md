# Operations

How to run, check and maintain Ledger Lakehouse. Commands are shown for bash; PowerShell equivalents are given where they differ.

- [Services](#services)
- [Two working modes](#two-working-modes)
- [Verifying the pipeline](#verifying-the-pipeline)
- [Reconciliation](#reconciliation)
- [Analytics with dbt](#analytics-with-dbt)
- [Orchestration with Dagster](#orchestration-with-dagster)
- [Table maintenance](#table-maintenance)
- [Seeing a change end to end](#seeing-a-change-end-to-end)
- [Configuration](#configuration)
- [Unit tests](#unit-tests)
- [Stopping and resetting](#stopping-and-resetting)
- [Upgrading from a Stage 1 database](#upgrading-from-a-stage-1-database)

---

## Services

| Service | Address | Role |
|---|---|---|
| PostgreSQL | `localhost:5432`, databases `ledger` and `iceberg_catalog` | The bank, and the Iceberg catalog |
| Generator | (no port) | Writes about 5 events per second |
| Kafka | `localhost:29092` from the host, `kafka:9092` from containers | Stores change events |
| Kafka Connect / Debezium | `localhost:8083` | Runs the CDC connector |
| Kafka UI | http://localhost:8080 | Topics, messages and connector status |
| SeaweedFS | `localhost:8333` | S3-compatible storage for the lakehouse |
| Spark streaming job | http://localhost:4040 | Kafka to Iceberg, every 10 seconds |
| Trino | http://localhost:8090 | SQL over the lakehouse and the bank (any username, no password) |
| dbt | command-line tool | Builds the analytics models; docs site on port 8085 |
| Dagster | http://localhost:3000 | Schedules, run history and asset graph |

---

## Two working modes

The full stack needs more than 8 GB of memory, so on an 8 GB machine the project runs in one of two modes. Data captured in streaming mode stays in the lakehouse while modelling mode runs.

| Mode | Running | Use it to |
|---|---|---|
| **Streaming** | PostgreSQL, generator, Kafka, Debezium, Kafka UI, SeaweedFS, Spark | Capture changes into bronze and silver |
| **Modelling** | PostgreSQL, SeaweedFS, Trino, Dagster | Build and query the dbt models; run scheduled jobs |

```bash
# Streaming mode
docker compose stop dagster trino
docker compose up -d postgres generator kafka connect connect-init kafka-ui seaweedfs spark-streaming

# Modelling mode
docker compose stop generator connect kafka kafka-ui spark-streaming
docker compose up -d postgres seaweedfs trino dagster
```

A plain `docker compose up -d` starts every service. When switching back to streaming mode, Debezium and Spark resume from their saved positions, so no changes are lost.

---

## Verifying the pipeline

In streaming mode:

**1. Services are up**

```bash
docker compose ps
```

`postgres` and `kafka` report `healthy`; the other services are running. `connect-init` exits after registering the connector, which is expected.

**2. The connector is running**

```bash
docker compose run --rm --entrypoint curl connect-init -s http://connect:8083/connectors/ledger-cdc/status
```

Both the connector and its task report `"state":"RUNNING"`.

**3. Spark is processing batches**

```bash
docker compose logs -f spark-streaming
```

One line per table per batch, for example:

```
batch 42 transactions    48 events  latency 1180-10950 ms
```

**4. Tables are registered in the catalog**

```bash
docker compose exec postgres psql -U iceberg -d iceberg_catalog -c "SELECT table_namespace, table_name FROM iceberg_tables ORDER BY 1, 2;"
```

Seven tables from the stream (three in `bronze`, three in `silver`, one in `ops`), plus the `analytics` tables once dbt has run.

**5. The source is internally consistent**

```bash
docker compose exec -T postgres psql -U postgres -d ledger < scripts/check_source.sql
```

PowerShell:

```powershell
Get-Content scripts/check_source.sql | docker compose exec -T postgres psql -U postgres -d ledger
```

The balance and transfer checks both return `0`.

---

## Reconciliation

`spark/jobs/verify.py` compares the lakehouse with the bank. It reads PostgreSQL directly as the read-only `cdc_user`.

| Check | Passes when |
|---|---|
| Row counts | Each silver table has exactly as many rows as its source table |
| Account balances | Every account's balance in silver equals its balance in PostgreSQL, to the cent |
| Ledger integrity | Inside the lakehouse, each account's transactions add up to its stored balance |
| Transfers | Every transfer has exactly two legs that net to zero |
| Parse errors | Bronze contains no unparseable messages |

It also prints p50, p95 and worst-case end-to-end latency for the last 15 minutes, and exits with code 1 if any check fails.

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

## Analytics with dbt

In modelling mode:

```bash
docker compose build dbt                     # first time only
docker compose run --rm dbt debug            # check the connection to Trino
docker compose run --rm dbt run              # build the models
```

dbt runs as a one-off container: it starts, runs one command and exits. The project folder is mounted into it, so edits to a model take effect on the next run without rebuilding.

**Documentation and lineage**

```bash
docker compose run --rm dbt docs generate --static
```

Open `dbt/target/static_index.html` in a browser. It contains every model, source and column description, and the lineage graph. Being a single file, it needs no server and can be published as a static page.

The models are described in [data-model.md](data-model.md#analytics-models).

---

## Orchestration with Dagster

Dagster runs the work that happens on a schedule and then stops. The streaming pipeline (Debezium and Spark) runs continuously and restarts itself, so it is not orchestrated.

| Job | Does | Schedule (Toronto time) |
|---|---|---|
| `refresh_analytics` | Builds the dbt models through Trino; each model is a Dagster asset | Every hour, on the hour |
| `lakehouse_maintenance` | Compacts small files and expires old snapshots on the seven tables Spark writes | Every night at 2:30 |

In modelling mode:

```bash
docker compose build dagster                 # first time only
docker compose up -d dagster
```

Open http://localhost:3000. The asset graph shows the bronze and silver tables flowing into the dbt models. Jobs can be launched from the UI; both schedules start switched off until they are turned on under **Automation**. Run history, logs and schedule settings are kept in the `dagster_home` volume.

The container runs `dagster dev`, which serves the UI and runs the scheduler in one process. The Dagster code and the dbt project are mounted from the repository, so a change takes effect after **Reload** in the UI.

---

## Table maintenance

Spark commits every 10 seconds, so each streaming table can receive up to about 8,640 commits a day. Each commit adds small data files and a snapshot. Without maintenance, queries open more and more small files and old snapshots keep their files on disk.

For each streaming table, the `lakehouse_maintenance` job:

1. records its data file and snapshot counts;
2. runs `ALTER TABLE ... EXECUTE optimize`, rewriting files below 100 MB into larger ones;
3. runs `ALTER TABLE ... EXECUTE expire_snapshots(retention_threshold => '7d')`, removing snapshots older than seven days and files only they referenced;
4. records the counts again and attaches the before-and-after table to the run in Dagster.

The dbt models are rebuilt in full on every run, so they never accumulate small files and are not maintained.

Run maintenance while the stream is stopped, as in modelling mode. Spark's silver MERGE rewrites files, and a MERGE and a compaction committing to the same table at once can conflict, in which case one fails and has to be retried.

**Expected scale.** At the default rate, four hours of streaming is 1,440 micro-batches. Bronze writes up to one file per Kafka partition per batch (3), and the ops table appends one small file per table per batch, giving roughly 4,300 files in each of `bronze.transactions_cdc`, `bronze.accounts_cdc` and `ops.cdc_batches`, about 4,000 in `bronze.customers_cdc`, and about 17,000 in total. Compaction brings each table down to about one file per partition. Silver stays small, because MERGE rewrites files instead of adding them. Actual counts depend on run time, event rate and how events spread across partitions; each maintenance run records the real numbers in Dagster.

**Inspecting files and snapshots.** At the Trino prompt (`docker compose exec trino trino`):

```sql
SELECT count(*) AS data_files FROM lake.bronze."transactions_cdc$files";
SELECT count(*) AS snapshots  FROM lake.bronze."transactions_cdc$snapshots";
```

Metadata tables need double quotes because of the `$`, so use the interactive prompt rather than `--execute` from PowerShell.

---

## Seeing a change end to end

**In Kafka** (streaming mode)

1. Open Kafka UI at http://localhost:8080, then **Topics → `ledger.public.accounts` → Messages**.
2. Freeze an account:

   ```bash
   docker compose exec postgres psql -U postgres -d ledger -c "UPDATE accounts SET status = 'FROZEN', updated_at = now() WHERE account_id = 1;"
   ```

3. Refresh Kafka UI. The newest message has `"op": "u"`, with `before.status = "OPEN"` and `after.status = "FROZEN"`.

**In bronze and silver** (streaming mode)

```bash
docker compose exec spark-streaming python -i /app/jobs/shell.py
```

```python
sql("SELECT account_id, status, _lsn FROM lake.silver.accounts WHERE account_id = 1").show()
sql("SELECT op, before.status, after.status, lsn FROM lake.bronze.accounts_cdc WHERE after.account_id = 1 ORDER BY lsn").show()
sql("SELECT committed_at, operation, summary['cdc.batch-id'] FROM lake.bronze.accounts_cdc.snapshots ORDER BY committed_at DESC LIMIT 5").show(truncate=False)
```

Silver shows the current status, bronze shows every change, and the snapshots table shows Iceberg's commit history, one commit per batch.

**In the analytics model** (modelling mode, after `dbt run`)

```bash
docker compose exec trino trino --execute "SELECT version, status, valid_from, valid_to, is_current FROM lake.analytics.account_status_history WHERE account_id = 1 ORDER BY version"
```

**Lakehouse and bank in one query** (modelling mode)

```bash
docker compose exec trino trino --execute "SELECT (SELECT count(*) FROM bank.public.accounts) AS in_bank, (SELECT count(*) FROM lake.silver.accounts) AS in_lakehouse"
```

---

## Configuration

Environment variables that can be set before `docker compose up`:

| Variable | Default | Effect |
|---|---|---|
| `GEN_RATE` | `5` | Events per second written by the generator |
| `GEN_LATE_RATIO` | `0.05` | Share of events with a backdated `event_time` |
| `POSTGRES_PORT` | `5432` | Host port for PostgreSQL, if 5432 is in use |
| `TRIGGER_INTERVAL` | `10 seconds` | How often Spark starts a micro-batch |
| `SPARK_DRIVER_MEMORY` | `1g` | Memory for the Spark driver |

PowerShell example:

```powershell
$env:GEN_RATE=20; docker compose up -d generator
```

Storage and catalog settings (endpoint, bucket, keys, JDBC URL) are passed to Spark in `docker-compose.yml` and read in `spark/jobs/common.py`, and set for Trino in `trino/catalog/lake.properties`. Moving to AWS S3 and Glue is a configuration change, not a code change.

Trino's container is capped at 1 GB of memory (`mem_limit`). Its image sizes the Java heap as a share of the container's limit, so without a cap it would claim most of Docker's memory.

All credentials in this repository are for local containers only.

---

## Unit tests

The CDC parsing and ordering logic is covered by unit tests built from hand-made Debezium messages. They need no Kafka, storage or catalog.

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

## Stopping and resetting

| Command | Effect |
|---|---|
| `docker compose down` | Stops all services and keeps the data |
| `docker compose up -d …` | Starts a mode again; Debezium and Spark resume from their saved positions |
| `docker compose down -v` | Stops everything and deletes all data for a clean start |

Reset everything together. Deleting only the Spark checkpoint volume would restart Spark's batch numbering, and bronze would treat new batches as already committed.

---

## Upgrading from a Stage 1 database

PostgreSQL only runs its init scripts on an empty data volume. If your volume was created before Stage 2, create the catalog database once:

```bash
docker compose exec -T postgres psql -U postgres -d ledger < postgres/02-iceberg-catalog.sql
```

PowerShell:

```powershell
Get-Content postgres/02-iceberg-catalog.sql | docker compose exec -T postgres psql -U postgres -d ledger
```
