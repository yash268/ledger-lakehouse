"""Spark session + Iceberg catalog configuration shared by every job."""

from __future__ import annotations

import logging
import os
import time

from pyspark.sql import SparkSession

ICEBERG_VERSION = "1.10.1"
SPARK_VERSION = "3.5.7"
PACKAGES = [
    f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}",
    f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
    f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}",
    "org.postgresql:postgresql:42.7.4",
]

CATALOG = "lake"


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


S3_ENDPOINT = env("S3_ENDPOINT", "http://seaweedfs:8333")
S3_BUCKET = env("S3_BUCKET", "warehouse")
S3_ACCESS_KEY = env("S3_ACCESS_KEY", "lakehouse")
S3_SECRET_KEY = env("S3_SECRET_KEY", "lakehouse_secret")
AWS_REGION = env("AWS_REGION", "us-east-1")

SOURCE_JDBC_URL = env("SOURCE_JDBC_URL", "jdbc:postgresql://postgres:5432/ledger")
SOURCE_JDBC_USER = env("SOURCE_JDBC_USER", "cdc_user")          # read-only role
SOURCE_JDBC_PASSWORD = env("SOURCE_JDBC_PASSWORD", "cdc_pass")

log = logging.getLogger("lakehouse")


def setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def build_spark(app_name: str, *, with_catalog: bool = True) -> SparkSession:
    b = (
        SparkSession.builder.appName(app_name)
        .master(env("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", env("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.jars.packages", ",".join(PACKAGES))
        .config("spark.jars.ivy", env("SPARK_IVY", "/opt/ivy"))   # jars are pre-downloaded at image build
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
    )
    if with_catalog:
        c = f"spark.sql.catalog.{CATALOG}"
        b = (
            b.config("spark.sql.extensions",
                     "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(c, "org.apache.iceberg.spark.SparkCatalog")
            # Catalog = which tables exist + where their current metadata file is.
            # Stored in Postgres (JDBC catalog). On AWS this becomes Glue: config only.
            .config(f"{c}.type", "jdbc")
            .config(f"{c}.uri", env("ICEBERG_JDBC_URI", "jdbc:postgresql://postgres:5432/iceberg_catalog"))
            .config(f"{c}.jdbc.user", env("ICEBERG_JDBC_USER", "iceberg"))
            .config(f"{c}.jdbc.password", env("ICEBERG_JDBC_PASSWORD", "iceberg_pass"))
            .config(f"{c}.jdbc.schema-version", "V1")
            # Data + metadata files live in S3-compatible storage (SeaweedFS locally).
            .config(f"{c}.warehouse", f"s3://{S3_BUCKET}/")
            .config(f"{c}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"{c}.s3.endpoint", S3_ENDPOINT)
            .config(f"{c}.s3.path-style-access", "true")
            .config(f"{c}.s3.access-key-id", S3_ACCESS_KEY)
            .config(f"{c}.s3.secret-access-key", S3_SECRET_KEY)
            .config(f"{c}.client.region", AWS_REGION)
            .config("spark.sql.defaultCatalog", CATALOG)
        )
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ensure_bucket(attempts: int = 30) -> None:
    """Create the warehouse bucket if needed, waiting for the storage service to come up."""
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError, EndpointConnectionError

    s3 = boto3.client(
        "s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY, region_name=AWS_REGION,
        config=Config(s3={"addressing_style": "path"}),
    )
    for attempt in range(1, attempts + 1):
        try:
            existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
            if S3_BUCKET not in existing:
                s3.create_bucket(Bucket=S3_BUCKET)
                log.info("Created bucket s3://%s", S3_BUCKET)
            return
        except (EndpointConnectionError, ClientError) as exc:
            log.info("Object storage not ready (attempt %d/%d): %s", attempt, attempts, exc)
            time.sleep(2)
    raise SystemExit(f"Could not reach object storage at {S3_ENDPOINT}")