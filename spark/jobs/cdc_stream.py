"""
Streaming job: Kafka (Debezium CDC) -> Iceberg bronze + silver.

Every micro-batch (default 10 s), for each source table:
  1. BRONZE  append every change event as-is (typed, plus Kafka/WAL metadata).
             Full history, nothing dropped, replayable.
  2. SILVER  MERGE the newest change per key into a current-state mirror of the
             source table (inserts, updates, deletes).
  3. METRICS record row counts and end-to-end latency (Postgres commit -> lakehouse).

Exactly-once:
  * Spark's checkpoint records which Kafka offsets each batch covered, so after a
    crash the same batch is replayed with the same batch_id.
  * Bronze tags each Iceberg commit with that batch_id and skips a batch it already
    committed, so a replay never duplicates history.
  * Silver only applies a change if it is newer (by WAL LSN) than what it holds,
    so replaying a MERGE is harmless.
"""

from __future__ import annotations

from datetime import timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import build_spark, ensure_bucket, env, log, setup_logging
from tables import BY_TOPIC, TABLES, TableSpec
from transform import KAFKA_SCHEMA, latest_per_key, parse_cdc

BATCH_PROPERTY = "cdc.batch-id"
METRICS_TABLE = "lake.ops.cdc_batches"


# --------------------------------------------------------------------- tables
def create_tables(spark: SparkSession) -> None:
    for ns in ("bronze", "silver", "ops"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{ns}")

    empty_kafka = spark.createDataFrame([], KAFKA_SCHEMA)
    for spec in TABLES:
        # Schemas come from the transformations themselves, so they can't drift apart.
        bronze = parse_cdc(empty_kafka, spec)
        if not spark.catalog.tableExists(spec.bronze_table):
            (bronze.writeTo(spec.bronze_table)
             .partitionedBy(F.days("kafka_timestamp"))
             .tableProperty("format-version", "2")
             .create())
            log.info("Created %s", spec.bronze_table)

        silver = latest_per_key(bronze, spec)
        if not spark.catalog.tableExists(spec.silver_table):
            w = silver.writeTo(spec.silver_table).tableProperty("format-version", "2")
            if spec.silver_partition:
                w = w.partitionedBy(F.days(spec.silver_partition))
            w.create()
            log.info("Created %s", spec.silver_table)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {METRICS_TABLE} (
            batch_id BIGINT, table_name STRING, events BIGINT, snapshot_events BIGINT,
            min_latency_ms BIGINT, max_latency_ms BIGINT, written_at TIMESTAMP
        ) USING iceberg
    """)


# --------------------------------------------------------------------- bronze
def last_committed_batch(spark: SparkSession, table: str) -> int:
    row = spark.sql(
        f"SELECT max(CAST(summary['{BATCH_PROPERTY}'] AS BIGINT)) AS b FROM {table}.snapshots"
    ).first()
    return row.b if row and row.b is not None else -1


def write_bronze(spark: SparkSession, bronze: DataFrame, spec: TableSpec, batch_id: int) -> bool:
    if batch_id <= last_committed_batch(spark, spec.bronze_table):
        log.warning("Batch %d already in %s (replay after restart); skipping append",
                    batch_id, spec.bronze_table)
        return False
    (bronze.write.format("iceberg")
     .option(f"snapshot-property.{BATCH_PROPERTY}", str(batch_id))
     .mode("append")
     .save(spec.bronze_table))
    return True


# --------------------------------------------------------------------- silver
NEWER = "(s._lsn > t._lsn OR (s._lsn = t._lsn AND s._kafka_offset > t._kafka_offset))"


def merge_silver(spark: SparkSession, bronze: DataFrame, spec: TableSpec, batch_id: int) -> None:
    src = latest_per_key(bronze, spec)
    view = f"src_{spec.name}_{batch_id}"
    src.createOrReplaceTempView(view)

    # Partition pruning for insert-only tables: a replayed row has the same
    # (immutable) created_at as its copy in silver, so we only need to scan
    # silver from the batch's earliest created_at onward (minus a safety margin).
    # Not used when the batch contains deletes, whose image may lack the column.
    prune = ""
    if spec.prune_col:
        stats = src.agg(F.min(spec.prune_col).alias("lo"),
                        F.max(F.when(F.col("_op") == "d", 1)).alias("has_delete")).first()
        if stats.lo is not None and not stats.has_delete:
            prune = f" AND t.{spec.prune_col} >= TIMESTAMP '{stats.lo - timedelta(days=1)}'"

    spark.sql(f"""
        MERGE INTO {spec.silver_table} t
        USING {view} s
        ON t.{spec.key} = s.{spec.key}{prune}
        WHEN MATCHED AND s._op = 'd' AND {NEWER} THEN DELETE
        WHEN MATCHED AND {NEWER} THEN UPDATE SET *
        WHEN NOT MATCHED AND s._op <> 'd' THEN INSERT *
    """)
    spark.catalog.dropTempView(view)


# -------------------------------------------------------------------- metrics
def record_metrics(spark: SparkSession, bronze: DataFrame, spec: TableSpec, batch_id: int) -> None:
    is_snapshot = F.coalesce(F.col("snapshot"), F.lit("false")) != "false"
    live = F.when(~is_snapshot, F.col("source_ts"))
    m = bronze.agg(
        F.count("*").alias("events"),
        F.count(F.when(is_snapshot, 1)).alias("snapshot_events"),
        F.min(live).alias("oldest"),
        F.max(live).alias("newest"),
    ).select(
        F.lit(batch_id).cast("bigint").alias("batch_id"),
        F.lit(spec.name).alias("table_name"),
        "events", "snapshot_events",
        # Latency = now (after the MERGE committed) minus Postgres commit time.
        ((F.expr("unix_micros(current_timestamp())") - F.expr("unix_micros(newest)")) / 1000)
        .cast("bigint").alias("min_latency_ms"),
        ((F.expr("unix_micros(current_timestamp())") - F.expr("unix_micros(oldest)")) / 1000)
        .cast("bigint").alias("max_latency_ms"),
        F.current_timestamp().alias("written_at"),
    )
    m.writeTo(METRICS_TABLE).append()
    r = m.first()
    log.info("batch %d %-12s %5d events  latency %s-%s ms",
             batch_id, spec.name, r.events, r.min_latency_ms, r.max_latency_ms)


# ---------------------------------------------------------------------- batch
def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    spark = batch_df.sparkSession
    batch_df.persist()
    try:
        topics = [r.topic for r in batch_df.select("topic").distinct().collect()]
        for topic in sorted(topics):
            spec = BY_TOPIC.get(topic)
            if spec is None:
                continue
            bronze = parse_cdc(batch_df.where(F.col("topic") == topic), spec).persist()
            try:
                write_bronze(spark, bronze, spec, batch_id)
                merge_silver(spark, bronze, spec, batch_id)
                record_metrics(spark, bronze, spec, batch_id)
            finally:
                bronze.unpersist()
    finally:
        batch_df.unpersist()


def main() -> None:
    setup_logging()
    ensure_bucket()
    spark = build_spark("ledger-cdc-to-iceberg")
    create_tables(spark)

    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", env("KAFKA_BOOTSTRAP", "kafka:9092"))
        # Pattern (not a fixed list) so the job can start before Debezium creates the topics.
        .option("subscribePattern", r"ledger\.public\..*")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", env("MAX_OFFSETS_PER_TRIGGER", "50000"))
        # A gap in a ledger is a correctness bug: fail loudly instead of skipping data.
        .option("failOnDataLoss", "true")
        .load()
    )

    query = (
        stream.writeStream
        .queryName("ledger_cdc")
        .foreachBatch(process_batch)
        .option("checkpointLocation", env("CHECKPOINT_DIR", "/checkpoints/ledger_cdc"))
        .trigger(processingTime=env("TRIGGER_INTERVAL", "10 seconds"))
        .start()
    )
    log.info("Streaming started: Kafka -> lake.bronze.* / lake.silver.* every %s",
             env("TRIGGER_INTERVAL", "10 seconds"))
    query.awaitTermination()


if __name__ == "__main__":
    main()