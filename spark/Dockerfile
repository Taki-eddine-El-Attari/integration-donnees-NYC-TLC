# G1: DuckDB and Spark in the same container, with the same files and the same memory limit.
FROM python:3.12-slim-trixie

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless libgomp1 \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==4.1.1 duckdb==2.0.1

WORKDIR /work
COPY src /work/src
COPY spark/compare.py /work/src/compare.py
CMD ["python", "src/compare.py"]
