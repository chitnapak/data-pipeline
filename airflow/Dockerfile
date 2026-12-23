FROM apache/airflow:2.9.3-python3.11

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow-providers-google==10.23.0" \
    "dbt-bigquery==1.8.3" \
    "pyarrow==17.0.0" \
    "pandas==2.2.3" \
    "requests==2.32.3"
