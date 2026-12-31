FROM python:3.12-slim-trixie

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home app && mkdir -p /app /state && chown app:app /app /state
WORKDIR /app
COPY --chown=app:app pyproject.toml ./
COPY --chown=app:app src ./src
RUN pip install --no-cache-dir -e .
USER app

# Download the Kafka connector now, so the container starts without Maven.
RUN python -c "from pyspark.sql import SparkSession; SparkSession.builder.config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1').getOrCreate().stop()"

ENV STATE_DIR=/state PYTHONUNBUFFERED=1
