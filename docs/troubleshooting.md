# Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `docker compose config` reports an unknown property | YAML indentation is off | Services must line up two spaces in under `services:` |
| PostgreSQL says the superuser password is not specified | An old container or an unsaved compose file | `docker compose down -v`, check the file is saved, start again |
| `connect-init` fails with `\r` or `Illegal option` | The shell script has Windows (CRLF) line endings | Save `register-connector.sh` with LF endings, then `docker compose run --rm connect-init` |
| Connector status is `FAILED` | Configuration or connection error | `docker compose logs connect`; the error is near the end |
| A client connects to Kafka but never receives data | It was given an address it cannot reach | Containers use `kafka:9092`; programs on the host use `localhost:29092` |
| Spark fails with an error about `iceberg_catalog` | The catalog database does not exist | Run `postgres/02-iceberg-catalog.sql` once (see [Upgrading from a Stage 1 database](operations.md#upgrading-from-a-stage-1-database)) |
| Spark cannot reach object storage | SeaweedFS is not running | `docker compose ps seaweedfs` and `docker compose logs seaweedfs` |
| A Spark command stops with no error message | The process was killed for using too much memory | Run one Spark session at a time; see [Reconciliation](operations.md#reconciliation) |
| Trino is killed or never becomes healthy | Not enough memory | Switch to modelling mode so the streaming services are stopped |
| Trino finds no tables in `lake` | Catalog name mismatch | `trino/catalog/lake.properties` must say `iceberg.jdbc-catalog.catalog-name=lake`, Spark's catalog name |
| A Trino query on a `$files` or `$snapshots` table fails from PowerShell | PowerShell mangles the double quotes | Run it at the interactive prompt: `docker compose exec trino trino` |
| `dbt debug` reports that `git` is missing | The dbt image has no Git | The Dockerfile installs it; rebuild with `docker compose build dbt` |
| The dbt docs page stays on its loading screen | A data file failed to load from the docs server | Use `dbt docs generate --static` and open `dbt/target/static_index.html` directly |
| Dagster shows a code location error | A Python error in `definitions.py`, or the dbt manifest could not be built | Click the error in the UI for details; fix it and click **Reload** |
| The maintenance job fails with a commit conflict | Spark was writing the same table | Run maintenance with the stream stopped (modelling mode) |
| Port already allocated | Another program uses the port | Change the host side of the port mapping in `docker-compose.yml` |

**Reading logs.** `docker compose logs <service> --tail 50` shows a service's recent output. For Spark, the real error is usually the first line mentioning `Exception` or `Error`.

**Checking memory.** `docker stats --no-stream` shows each container's memory use. If the total is close to Docker's limit, stop the services the current mode doesn't need.
