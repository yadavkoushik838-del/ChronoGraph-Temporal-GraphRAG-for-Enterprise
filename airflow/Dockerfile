FROM apache/airflow:2.10.4-python3.11

USER root
RUN mkdir -p /opt/chronograph/backend /opt/chronograph/data /opt/chronograph/state \
    && chown -R airflow:root /opt/chronograph \
    && chmod 1777 /opt/chronograph/state

USER airflow
COPY --chown=airflow:root airflow/requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 -r /tmp/requirements-airflow.txt

COPY --chown=airflow:root backend/app /opt/chronograph/backend/app
COPY --chown=airflow:root backend/alembic.ini /opt/chronograph/backend/alembic.ini
COPY --chown=airflow:root backend/alembic /opt/chronograph/backend/alembic
COPY --chown=airflow:root data /opt/chronograph/data
COPY --chown=airflow:root airflow/dags /opt/airflow/dags

ENV PYTHONPATH=/opt/chronograph/backend \
    DATA_DIR=/opt/chronograph/data \
    CHRONOGRAPH_STORAGE_DIR=/opt/chronograph/state \
    AIRFLOW__CORE__LOAD_EXAMPLES=False
