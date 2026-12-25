"""
Dagster definitions for Ledger Lakehouse.

  refresh_analytics   runs the dbt models (through Trino), hourly
  lakehouse_maintenance   compacts small files and expires old snapshots on the
                          streaming tables (through Trino), nightly

The streaming pipeline (Debezium, Spark) runs continuously on its own and is not
orchestrated here: Dagster handles the jobs that run on a schedule and then stop.
"""

import os
from pathlib import Path

import dagster as dg
import trino
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

TIMEZONE = "America/Toronto"

# --------------------------------------------------------------------- dbt
DBT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", "/dbt"))
dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)
dbt_project.prepare_if_dev()  # under `dagster dev`, runs `dbt parse` to build the manifest


@dbt_assets(manifest=dbt_project.manifest_path)
def ledger_dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    """Every dbt model becomes a Dagster asset; this builds them with `dbt run`."""
    yield from dbt.cli(["run"], context=context).stream()


refresh_analytics = dg.define_asset_job(
    name="refresh_analytics",
    selection=dg.AssetSelection.assets(ledger_dbt_models),
    description="Rebuild the dbt analytics models through Trino.",
)

refresh_analytics_hourly = dg.ScheduleDefinition(
    name="refresh_analytics_hourly",
    job=refresh_analytics,
    cron_schedule="0 * * * *",
    execution_timezone=TIMEZONE,
)


# ------------------------------------------------------------- maintenance
class TrinoResource(dg.ConfigurableResource):
    """Connection settings for Trino. Runs one statement at a time."""

    host: str = os.environ.get("TRINO_HOST", "trino")
    port: int = int(os.environ.get("TRINO_PORT", "8080"))
    user: str = "dagster"

    def query(self, sql: str) -> list:
        conn = trino.dbapi.connect(host=self.host, port=self.port, user=self.user, catalog="lake")
        try:
            cur = conn.cursor()
            cur.execute(sql)
            return cur.fetchall()
        finally:
            conn.close()


# Tables Spark writes every 10 seconds. The dbt tables are rebuilt in full each
# run, so they never collect small files and are not maintained here.
STREAMING_TABLES = [
    "bronze.customers_cdc",
    "bronze.accounts_cdc",
    "bronze.transactions_cdc",
    "silver.customers",
    "silver.accounts",
    "silver.transactions",
    "ops.cdc_batches",
]

# Trino refuses a retention below iceberg.expire-snapshots.min-retention (default 7d).
# Keeping a week of snapshots also keeps the batch ids the bronze writer uses to
# skip replayed batches after a restart.
SNAPSHOT_RETENTION = "7d"


def _counts(lake: TrinoResource, table: str) -> tuple:
    schema, name = table.split(".")
    files = lake.query(f'SELECT count(*) FROM lake.{schema}."{name}$files"')[0][0]
    snapshots = lake.query(f'SELECT count(*) FROM lake.{schema}."{name}$snapshots"')[0][0]
    return files, snapshots


@dg.op(description="Compact small files and expire old snapshots on each streaming table.")
def compact_and_expire(context: dg.OpExecutionContext, lake: TrinoResource) -> dg.Output[None]:
    rows = ["| Table | Files before | Files after | Snapshots before | Snapshots after |",
            "|---|---|---|---|---|"]
    total_before = total_after = 0
    for table in STREAMING_TABLES:
        files_before, snaps_before = _counts(lake, table)
        lake.query(f"ALTER TABLE lake.{table} EXECUTE optimize")
        lake.query(f"ALTER TABLE lake.{table} EXECUTE expire_snapshots(retention_threshold => '{SNAPSHOT_RETENTION}')")
        files_after, snaps_after = _counts(lake, table)
        total_before += files_before
        total_after += files_after
        rows.append(f"| {table} | {files_before} | {files_after} | {snaps_before} | {snaps_after} |")
        context.log.info(f"{table}: files {files_before} -> {files_after}, "
                         f"snapshots {snaps_before} -> {snaps_after}")
    return dg.Output(None, metadata={
        "files_before": total_before,
        "files_after": total_after,
        "per_table": dg.MetadataValue.md("\n".join(rows)),
    })


@dg.job(description="Nightly Iceberg maintenance on the tables the streaming job writes.")
def lakehouse_maintenance():
    compact_and_expire()


lakehouse_maintenance_nightly = dg.ScheduleDefinition(
    name="lakehouse_maintenance_nightly",
    job=lakehouse_maintenance,
    cron_schedule="30 2 * * *",
    execution_timezone=TIMEZONE,
)


# --------------------------------------------------------------- everything
defs = dg.Definitions(
    assets=[ledger_dbt_models],
    jobs=[refresh_analytics, lakehouse_maintenance],
    schedules=[refresh_analytics_hourly, lakehouse_maintenance_nightly],
    resources={
        "dbt": DbtCliResource(project_dir=dbt_project),
        "lake": TrinoResource(),
    },
)