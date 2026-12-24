"""
Interactive PySpark session with the lakehouse catalog configured.
Open it with:
  docker compose exec spark-streaming python -i /app/jobs/shell.py
then try:
  sql("SHOW TABLES IN lake.silver").show()
  sql("SELECT status, count(*) FROM lake.silver.accounts GROUP BY 1").show()
  sql("SELECT * FROM lake.bronze.accounts_cdc WHERE op = 'u' ORDER BY lsn DESC LIMIT 5").show(truncate=False)
  sql("SELECT * FROM lake.silver.accounts.snapshots").show()        # Iceberg commit history
"""

from common import build_spark

spark = build_spark("ledger-shell")
sql = spark.sql
print(__doc__)