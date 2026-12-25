FROM python:3.12-slim

# git: dbt checks for it, and dbt deps uses it for packages hosted in Git repositories.
RUN apt-get update \
 && apt-get install -y --no-install-recommends git \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/dagster/app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

ENV DAGSTER_HOME=/opt/dagster/home \
    DBT_PROJECT_DIR=/dbt \
    PYTHONUNBUFFERED=1
RUN mkdir -p $DAGSTER_HOME
COPY dagster.yaml $DAGSTER_HOME/dagster.yaml
COPY ledger_orchestration ./ledger_orchestration

EXPOSE 3000
# `dagster dev` runs the web UI and the scheduler (daemon) in one process: simplest for one machine.
CMD ["dagster", "dev", "-h", "0.0.0.0", "-p", "3000", "-m", "ledger_orchestration.definitions"]