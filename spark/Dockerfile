FROM python:3.11-slim-bookworm

# Java runtime for Spark. procps provides `ps`, which Spark's scripts expect.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

ENV TZ=UTC \
    SPARK_IVY=/opt/ivy \
    PYTHONPATH=/app/jobs \
    PYTHONUNBUFFERED=1

# Download Iceberg / Kafka / Postgres jars now, so containers start offline and fast.
COPY jobs/common.py jobs/prefetch.py /app/jobs/
RUN python /app/jobs/prefetch.py

COPY jobs/ /app/jobs/
COPY tests/ /app/tests/

CMD ["python", "/app/jobs/cdc_stream.py"]