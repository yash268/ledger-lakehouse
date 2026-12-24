"""Runs once at image build time to download the Spark/Iceberg/Kafka jars into the image."""

from common import build_spark

build_spark("prefetch", with_catalog=False).stop()
print("Jars cached.")