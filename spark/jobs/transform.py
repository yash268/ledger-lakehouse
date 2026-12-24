"""
Pure DataFrame transformations (no Kafka, no Iceberg), so they can be unit-tested.

  parse_cdc       Kafka records  -> bronze rows (one per change event, typed)
  latest_per_key  bronze rows    -> one row per primary key: the newest change
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (BinaryType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

from tables import TableSpec

# The shape of a DataFrame read from Spark's Kafka source.
KAFKA_SCHEMA = StructType([
    StructField("key", BinaryType()),
    StructField("value", BinaryType()),
    StructField("topic", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("timestamp", TimestampType()),
    StructField("timestampType", IntegerType()),
])


def envelope_schema(spec: TableSpec) -> StructType:
    """Debezium change-event envelope (JSON converter, schemas disabled)."""
    row = spec.json_schema()
    return StructType([
        StructField("before", row),
        StructField("after", row),
        StructField("op", StringType()),          # c=create, u=update, d=delete, r=snapshot read
        StructField("ts_ms", LongType()),         # when Debezium processed the event
        StructField("source", StructType([
            StructField("ts_ms", LongType()),     # when the change was committed in Postgres
            StructField("snapshot", StringType()),
            StructField("txId", LongType()),
            StructField("lsn", LongType()),       # position in the Postgres WAL
            StructField("table", StringType()),
        ])),
    ])


def _typed(row: Column, spec: TableSpec) -> Column:
    """Convert a parsed JSON row to proper types; stays NULL when the row is NULL."""
    fields = [
        (F.to_timestamp(row[c]) if c in spec.timestamp_cols else row[c]).alias(c)
        for c, _ in spec.columns
    ]
    return F.when(row.isNotNull(), F.struct(*fields))


def _millis_to_ts(col: Column) -> Column:
    return F.timestamp_millis(col)


def parse_cdc(kafka_df: DataFrame, spec: TableSpec) -> DataFrame:
    """
    Kafka records -> bronze rows. Nothing is dropped: a message that fails to parse
    keeps its raw_value and gets op = NULL, so it can be found and replayed later.
    """
    e = F.from_json(F.col("value").cast("string"), envelope_schema(spec)).alias("e")
    return (
        kafka_df
        .where(F.col("value").isNotNull())        # ignore Kafka tombstones
        .select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("key").cast("string").alias("raw_key"),
            F.col("value").cast("string").alias("raw_value"),
            e,
        )
        .select(
            "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "raw_key", "raw_value",
            F.col("e.op").alias("op"),
            F.col("e.source.lsn").alias("lsn"),
            F.col("e.source.txId").alias("tx_id"),
            F.col("e.source.snapshot").alias("snapshot"),
            _millis_to_ts(F.col("e.source.ts_ms")).alias("source_ts"),
            _millis_to_ts(F.col("e.ts_ms")).alias("cdc_ts"),
            _typed(F.col("e.before"), spec).alias("before"),
            _typed(F.col("e.after"), spec).alias("after"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


def latest_per_key(bronze_df: DataFrame, spec: TableSpec) -> DataFrame:
    """
    Collapse a batch of change events to the newest one per primary key.

    Order: WAL position (lsn), then Kafka offset. Debezium keys messages by primary
    key, so all changes to one row land in one partition, in commit order.
    For deletes the row image comes from `before` (it carries the key).
    """
    key = F.coalesce(F.col(f"after.{spec.key}"), F.col(f"before.{spec.key}"))
    newest_first = Window.partitionBy("_key").orderBy(
        F.col("lsn").desc_nulls_last(), F.col("kafka_offset").desc()
    )
    image = F.when(F.col("op") == "d", F.col("before")).otherwise(F.col("after"))

    return (
        bronze_df
        .where(F.col("op").isNotNull())
        .withColumn("_key", key)
        .where(F.col("_key").isNotNull())
        .withColumn("_rn", F.row_number().over(newest_first))
        .where(F.col("_rn") == 1)
        .withColumn("_image", image)
        .select(
            *[F.col(f"_image.{c}").alias(c) for c, _ in spec.columns],
            F.col("op").alias("_op"),
            F.col("lsn").alias("_lsn"),
            F.col("kafka_offset").alias("_kafka_offset"),
            F.col("source_ts").alias("_source_ts"),
            F.current_timestamp().alias("_loaded_at"),
        )
    )