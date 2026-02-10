"""
=============================================================================
Airflow DAG - Flight Data Lambda Architecture Pipeline
=============================================================================
Orchestrates the full data pipeline:
  1. Verify infrastructure (HDFS, Kafka, ClickHouse, Spark)
  2. Upload 2017 CSV to HDFS
  3. Run Spark batch job (clean → Parquet → ClickHouse KPIs)
  4. Create Kafka topic for 2018 data
  5. Launch Kafka producer (simulate 2018 real-time stream)
  6. Launch Spark Streaming job (consume & aggregate → ClickHouse)
=============================================================================
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# ─── Default args ────────────────────────────────────────────
default_args = {
    "owner": "lambda-arch",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

dag = DAG(
    dag_id="flight_lambda_pipeline",
    default_args=default_args,
    description="Lambda Architecture pipeline for flight analytics",
    schedule_interval=None,  # Triggered manually
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["flights", "lambda", "batch", "streaming"],
)


# ─── Task Functions ──────────────────────────────────────────

def check_hdfs_health(**kwargs):
    """Verify HDFS namenode is reachable."""
    import requests
    url = "http://namenode:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus"
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    state = data["beans"][0]["State"]
    print(f"[CHECK] HDFS NameNode state: {state}")
    if state != "active":
        raise Exception(f"HDFS NameNode is not active: {state}")


def check_clickhouse_health(**kwargs):
    """Verify ClickHouse is reachable and database exists."""
    from clickhouse_driver import Client
    client = Client(host="clickhouse", port=9000)
    result = client.execute("SELECT 1")
    print(f"[CHECK] ClickHouse ping: {result}")
    # Ensure database exists
    client.execute("CREATE DATABASE IF NOT EXISTS flights")
    print("[CHECK] ClickHouse 'flights' database ready")


def check_kafka_health(**kwargs):
    """Verify Kafka broker is reachable."""
    from kafka import KafkaAdminClient
    from kafka.errors import NoBrokersAvailable
    import time

    for attempt in range(10):
        try:
            admin = KafkaAdminClient(bootstrap_servers="kafka:9092")
            topics = admin.list_topics()
            print(f"[CHECK] Kafka topics: {topics}")
            admin.close()
            return
        except NoBrokersAvailable:
            print(f"[CHECK] Kafka not ready, retrying... ({attempt+1}/10)")
            time.sleep(5)
    raise Exception("Kafka broker not available after retries")


def upload_csv_to_hdfs(**kwargs):
    """Upload 2017.csv to HDFS Data Lake."""
    import subprocess
    # Using webhdfs REST API to upload
    import requests

    local_path = "/opt/airflow/data/2017.csv"
    hdfs_dir = "/datalake/flights/raw"
    hdfs_path = f"{hdfs_dir}/2017.csv"

    # Create directory
    requests.put(
        f"http://namenode:9870/webhdfs/v1{hdfs_dir}?op=MKDIRS",
        timeout=30
    )

    # Check if file already exists
    resp = requests.get(
        f"http://namenode:9870/webhdfs/v1{hdfs_path}?op=GETFILESTATUS",
        timeout=30
    )
    if resp.status_code == 200:
        print(f"[HDFS] File already exists: {hdfs_path}")
        return

    # Upload via WebHDFS – create
    resp = requests.put(
        f"http://namenode:9870/webhdfs/v1{hdfs_path}?op=CREATE&overwrite=true&noredirect=true",
        timeout=30
    )
    location = resp.json().get("Location")
    if location:
        # Follow redirect to datanode
        with open(local_path, "rb") as f:
            resp2 = requests.put(location, data=f, timeout=600)
            resp2.raise_for_status()
    print(f"[HDFS] Uploaded {local_path} → {hdfs_path}")


def create_kafka_topic(**kwargs):
    """Create Kafka topic for 2018 flight data."""
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers="kafka:9092")
    topic = NewTopic(
        name="flights-2018-raw",
        num_partitions=3,
        replication_factor=1,
    )
    try:
        admin.create_topics([topic])
        print("[KAFKA] Created topic: flights-2018-raw")
    except TopicAlreadyExistsError:
        print("[KAFKA] Topic already exists: flights-2018-raw")
    finally:
        admin.close()


def run_kafka_producer(**kwargs):
    """Run the Kafka producer to stream 2018 CSV data."""
    import csv
    import json
    import time
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    csv_file = "/opt/airflow/data/2018.csv"
    columns = [
        "FL_DATE", "OP_CARRIER", "OP_CARRIER_FL_NUM", "ORIGIN", "DEST",
        "CRS_DEP_TIME", "DEP_TIME", "DEP_DELAY", "TAXI_OUT", "WHEELS_OFF",
        "WHEELS_ON", "TAXI_IN", "CRS_ARR_TIME", "ARR_TIME", "ARR_DELAY",
        "CANCELLED", "CANCELLATION_CODE", "DIVERTED", "CRS_ELAPSED_TIME",
        "ACTUAL_ELAPSED_TIME", "AIR_TIME", "DISTANCE", "CARRIER_DELAY",
        "WEATHER_DELAY", "NAS_DELAY", "SECURITY_DELAY", "LATE_AIRCRAFT_DELAY",
    ]

    float_cols = {
        "DEP_TIME", "DEP_DELAY", "TAXI_OUT", "WHEELS_OFF", "WHEELS_ON",
        "TAXI_IN", "ARR_TIME", "ARR_DELAY", "CANCELLED", "DIVERTED",
        "CRS_ELAPSED_TIME", "ACTUAL_ELAPSED_TIME", "AIR_TIME", "DISTANCE",
        "CARRIER_DELAY", "WEATHER_DELAY", "NAS_DELAY", "SECURITY_DELAY",
        "LATE_AIRCRAFT_DELAY",
    }
    int_cols = {"OP_CARRIER_FL_NUM", "CRS_DEP_TIME", "CRS_ARR_TIME"}

    sent = 0
    with open(csv_file, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            record = {}
            for col in columns:
                val = row.get(col, "")
                if col in float_cols:
                    try:
                        record[col] = float(val) if val and val.strip() else None
                    except ValueError:
                        record[col] = None
                elif col in int_cols:
                    try:
                        record[col] = int(float(val)) if val and val.strip() else None
                    except ValueError:
                        record[col] = None
                else:
                    record[col] = val.strip() if val else None

            producer.send("flights-2018-raw", value=record)
            sent += 1
            if sent % 50000 == 0:
                producer.flush()
                print(f"[PRODUCER] Sent {sent:,} records...")

    producer.flush()
    producer.close()
    print(f"[PRODUCER] Finished sending {sent:,} records")


# ─── DAG Tasks ───────────────────────────────────────────────

t_check_hdfs = PythonOperator(
    task_id="check_hdfs",
    python_callable=check_hdfs_health,
    dag=dag,
)

t_check_clickhouse = PythonOperator(
    task_id="check_clickhouse",
    python_callable=check_clickhouse_health,
    dag=dag,
)

t_check_kafka = PythonOperator(
    task_id="check_kafka",
    python_callable=check_kafka_health,
    dag=dag,
)

t_upload_hdfs = PythonOperator(
    task_id="upload_csv_to_hdfs",
    python_callable=upload_csv_to_hdfs,
    dag=dag,
)

t_spark_batch = SparkSubmitOperator(
    task_id="spark_batch_processing",
    application="/opt/spark-apps/batch_processing.py",
    conn_id="spark_default",
    conf={
        "spark.master": "spark://spark-master:7077",
        "spark.executor.memory": "1g",
        "spark.driver.memory": "1g",
    },
    packages="com.github.housepower:clickhouse-native-jdbc-shaded:2.7.1",
    dag=dag,
)

t_create_topic = PythonOperator(
    task_id="create_kafka_topic",
    python_callable=create_kafka_topic,
    dag=dag,
)

t_kafka_producer = PythonOperator(
    task_id="run_kafka_producer",
    python_callable=run_kafka_producer,
    execution_timeout=timedelta(hours=2),
    dag=dag,
)

t_spark_streaming = SparkSubmitOperator(
    task_id="spark_streaming",
    application="/opt/spark-apps/stream_processing.py",
    conn_id="spark_default",
    conf={
        "spark.master": "spark://spark-master:7077",
        "spark.executor.memory": "1g",
        "spark.driver.memory": "1g",
    },
    packages="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,com.github.housepower:clickhouse-native-jdbc-shaded:2.7.1",
    dag=dag,
)

# ─── Task Dependencies ──────────────────────────────────────
# Infrastructure checks run in parallel
[t_check_hdfs, t_check_clickhouse, t_check_kafka]

# After HDFS check → upload CSV → batch processing
t_check_hdfs >> t_upload_hdfs >> t_spark_batch

# After Kafka check → create topic → producer + streaming
t_check_kafka >> t_create_topic >> [t_kafka_producer, t_spark_streaming]

# ClickHouse must be ready before batch and streaming write to it
t_check_clickhouse >> t_spark_batch
t_check_clickhouse >> t_spark_streaming
