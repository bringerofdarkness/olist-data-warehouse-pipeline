FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/default-java \
    POSTGRES_JDBC_JAR=/opt/spark-jars/postgresql-42.7.4.jar

RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /opt/spark-jars \
    && curl -fsSL https://jdbc.postgresql.org/download/postgresql-42.7.4.jar -o "${POSTGRES_JDBC_JAR}"

WORKDIR /app

COPY docker/spark/requirements.txt /tmp/spark-requirements.txt
RUN pip install --no-cache-dir -r /tmp/spark-requirements.txt

COPY config.py /app/config.py
COPY spark /app/spark

CMD ["python", "/app/spark/monthly_revenue.py"]
