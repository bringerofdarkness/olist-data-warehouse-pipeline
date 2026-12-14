FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY docker/kafka/requirements.txt /tmp/kafka-requirements.txt
RUN pip install --no-cache-dir -r /tmp/kafka-requirements.txt

COPY config.py /app/config.py
COPY sql/07_bronze_stream_orders.sql /app/sql/07_bronze_stream_orders.sql
COPY kafka /app/kafka

CMD ["python", "--version"]
