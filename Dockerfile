# Airflow image with the ETL package baked in.
ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.11

COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

ENV PYTHONPATH=/opt/airflow \
    ETL_DATA_DIR=/opt/airflow/data \
    ETL_SQL_DIR=/opt/airflow/sql

COPY --chown=airflow:root etl/  /opt/airflow/etl/
COPY --chown=airflow:root sql/  /opt/airflow/sql/
COPY --chown=airflow:root dags/ /opt/airflow/dags/
