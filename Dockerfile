FROM jupyter/base-notebook:python-3.11

USER root

# PySpark precisa de uma JVM
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jdk-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

USER ${NB_UID}

RUN pip install --no-cache-dir \
    pyspark==3.5.0 \
    delta-spark==3.1.0 \
    pandas \
    duckdb

WORKDIR /home/jovyan/work
