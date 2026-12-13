# Local dev image: Spark 3.5 + Delta on JDK 17 (Databricks Runtime 15.4 pairing).
#
#   docker build -f docker/dev.Dockerfile -t ecommerce-delta-dev:3.5 .
#   docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 \
#     python -m pytest -q
FROM python:3.10-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
      openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYSPARK_PYTHON=python3

RUN pip install --no-cache-dir \
      pyspark==3.5.0 delta-spark==3.2.0 pytest==8.* chispa==0.12.* ruff==0.17.*

WORKDIR /workspace
