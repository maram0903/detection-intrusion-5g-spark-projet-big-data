# Une seule image pour le maitre Spark, les workers et Jupyter :
# meme version de Python partout (exigence de PySpark).
FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps libgomp1 && rm -rf /var/lib/apt/lists/*
COPY docker/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark \
    PYSPARK_PYTHON=python3 PYTHONPATH=/app/src PYTHONUNBUFFERED=1
WORKDIR /app
