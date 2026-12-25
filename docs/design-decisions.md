# Design decisions

Why each part of Ledger Lakehouse is built the way it is.

- [Source and change capture](#source-and-change-capture)
- [Lakehouse](#lakehouse)
- [Analytics](#analytics)
- [Orchestration](#orchestration)

---

## Source and change capture

**Integer cents for money.** Floating-point numbers round, and a ledger cannot be off by a fraction of a cent. Integers also keep change events readable, because Debezium encodes `NUMERIC` columns as raw bytes by default.

**An append-only ledger.** Transactions are never updated or deleted; mistakes are corrected with reversal rows. This mirrors real ledgers, keeps a complete audit trail, and gives reconciliation a fixed history to compare against.

**Change data capture over batch extraction.** A nightly copy only sees the state at the moment it runs and misses intermediate changes, such as an account frozen and unfrozen within the day. Reading the log captures every committed change, in commit order, with no query load on the source.

**The full change envelope.** Events keep Debezium's `before` and `after` images and source metadata rather than being flattened. Later stages need the previous values to build history and the LSN to order and de-duplicate changes.

**Least-privilege access.** The application role cannot read the replication stream, the CDC role cannot write a single row, and the Iceberg catalog lives in its own database with its own owner. The publication is created in advance, so Debezium does not need ownership of the tables.

**Two timestamps on every transaction.** `event_time` records when something happened; `created_at` records when it was written. About 5% of events are deliberately backdated by up to six hours, so downstream stages have to handle late data correctly.

**Idempotent setup.** The connector is registered with an HTTP `PUT`, so running the setup again replaces the configuration rather than failing or creating a duplicate.

---

## Lakehouse

**Bronze and silver from one Kafka read.** Each micro-batch is parsed once, appended to bronze for full history, and merged into silver for current state.

**Exactly-once results from at-least-once delivery.** Debezium can deliver an event twice, and Spark replays an unfinished batch after a crash. Two guards make that harmless:

- Bronze tags each Iceberg commit with its Spark batch id (`cdc.batch-id` in the snapshot summary) and skips a batch that is already committed.
- Silver only applies a change whose LSN is newer than the row it holds, so replaying a MERGE changes nothing.

**Ordering by log position, not arrival time.** Within a batch, the newest change per key wins by LSN, then Kafka offset. PostgreSQL's row locks mean two transactions cannot change the same row at once, so per-row LSN order is commit order. Late-arriving events keep their real `event_time` but never overwrite newer state.

**Nothing dropped silently.** A message that fails to parse stays in bronze with its raw JSON and `op = NULL`, and reconciliation reports it. The Kafka source uses `failOnDataLoss=true`, so the job stops rather than skipping money movements if offsets disappear.

**A cheaper MERGE on the ledger.** `silver.transactions` is partitioned by day of `created_at`, and its MERGE only scans partitions from the batch's earliest `created_at` minus one day. This is safe because ledger rows never change after they are written.

**Schemas defined once.** `tables.py` describes each source table. Iceberg tables are created from the transformation output itself, so table schemas and code cannot drift apart.

**A portable catalog.** Iceberg's JDBC catalog runs in PostgreSQL locally. On AWS the same tables would use Glue, with configuration changes only.

**S3-compatible storage.** MinIO was the usual local choice, but it stopped publishing free Docker images in October 2025. SeaweedFS provides the same S3 API, so the code would write to Amazon S3 unchanged.

**A self-contained Spark image.** The Dockerfile pins Spark, Iceberg and the Kafka and PostgreSQL drivers, and downloads the jars at build time. Containers start without network access to package repositories, and the same image can run anywhere.

---

## Analytics

**Two engines, one catalog.** Spark is good at long-running streaming writes; Trino is good at fast interactive SQL. Both use the same Iceberg catalog and storage, so a table Spark writes is immediately readable in Trino under the same name.

**History from bronze, not silver.** Silver only holds each row's current state. The status history is rebuilt from bronze, which kept every change, so it can answer questions about any point in time.

**History tracks status, not every update.** Every transaction also updates its account's balance, so most account changes are balance-only. A new history version starts only when the status changes; without this filter, each account would have hundreds of identical OPEN rows.

**Business days in the bank's time zone.** Daily balances group transactions by `event_time` converted to `America/Toronto`, so a purchase at 9 p.m. Toronto time counts on that day, not the next UTC day, and a late-arriving transaction lands on the day it happened.

**Full rebuilds over incremental models.** Each dbt run rebuilds its tables from scratch. At this data size that is fast, always correct, and handles late events without extra logic. At larger sizes the next step would be incremental models that recompute only the last few days.

**The source is queryable, read-only, from the same engine.** Trino's `bank` catalog connects to PostgreSQL as `cdc_user`, so the lakehouse and the bank can be compared in a single SQL query without any write access to the source.

---

## Orchestration

**Orchestrate scheduled work, not the stream.** Debezium and Spark are long-running services with their own checkpoints and restart policies. Dagster owns the jobs that start, finish and need a record of success or failure.

**dbt models as assets.** dagster-dbt reads dbt's manifest and turns every model into an asset, with the sources it reads as upstream assets. The lineage in Dagster matches dbt's, and each run shows which models were built.

**Maintenance through Trino, not Spark.** Trino can compact files and expire snapshots with SQL, so the nightly job needs no second Spark session. On an 8 GB machine that keeps maintenance within the memory modelling mode already uses.

**A seven-day snapshot retention.** Trino rejects retentions below its catalog minimum, seven days by default, and the longer window has a second purpose here: the bronze writer reads recent snapshot summaries to recognise a batch it already committed. Expiring those snapshots too aggressively could let a replay after a crash append a batch twice.

**Measurements recorded with every run.** The maintenance job attaches file and snapshot counts before and after each table's maintenance to the run, so its effect is visible in Dagster rather than assumed.

**One process on one machine.** `dagster dev` runs the UI and the scheduler together. A production deployment would separate them and use PostgreSQL for Dagster's run storage; for a single laptop, one process is simpler and lighter.

**Two working modes.** The streaming stack and the analytics stack each fit in 8 GB, but not together. Splitting them keeps every component without buying more memory, and both modes share the same lakehouse, so nothing is lost when switching.
