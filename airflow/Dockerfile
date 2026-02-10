FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jdk curl \
    && rm -rf /var/lib/apt/lists/*

USER airflow

RUN pip install --no-cache-dir \
    apache-airflow-providers-apache-spark==4.9.0 \
    apache-airflow-providers-apache-kafka==1.4.0 \
    kafka-python==2.0.2 \
    clickhouse-driver==0.2.9 \
    requests \
    pyspark==3.5.0
