FROM apache/airflow:2.10.5

USER airflow

COPY docker/airflow/requirements.txt /tmp/olist-requirements.txt
RUN pip install --no-cache-dir -r /tmp/olist-requirements.txt
