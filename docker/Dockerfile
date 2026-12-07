# One image for Airflow (webserver, scheduler), the pipeline code and the simulated sales API.
FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends postgresql-client \
    && rm -rf /var/lib/apt/lists/*

USER airflow
COPY requirements.txt requirements-dbt.txt /tmp/
# Pipeline libraries, pinned to Airflow's official constraints so nothing in Airflow breaks.
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
      -c https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt
# dbt lives in its own virtual environment so its dependencies never clash with Airflow's.
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

ENV PROJECT_DIR=/opt/project \
    PYTHONPATH=/opt/project \
    DBT_BIN=/home/airflow/dbt-venv/bin/dbt \
    DBT_PROFILES_DIR=/opt/project/dbt
COPY --chown=airflow:root . /opt/project
WORKDIR /opt/project
