FROM apache/airflow:2.9.1-python3.11

USER root

# Java requis pour spark-submit
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jdk-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow

# PySpark (fournit spark-submit) + provider Spark pour Airflow
RUN pip install --no-cache-dir \
    pyspark==3.5.1 \
    apache-airflow-providers-apache-spark==4.7.1
