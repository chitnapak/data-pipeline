FROM apache/airflow:2.9.3-python3.11

USER root
RUN mkdir -p /opt/dbt_venv && chown airflow:root /opt/dbt_venv

USER airflow

# Install dbt-bigquery in an isolated venv (official Airflow best practice)
# to avoid dependency conflicts with apache/airflow's pinned libraries.
RUN python -m venv /opt/dbt_venv \
    && /opt/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/dbt_venv/bin/pip install --no-cache-dir "dbt-bigquery==1.8.3"

ENV PATH="/opt/dbt_venv/bin:${PATH}"
