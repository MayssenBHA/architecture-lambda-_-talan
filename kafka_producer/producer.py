"""
=============================================================================
Kafka Producer - Simulates Real-Time Flight Data from 2018.csv
=============================================================================
Reads 2018.csv row-by-row and publishes each record as JSON to Kafka topic
'flights-2018-raw', simulating a real-time data stream.
=============================================================================
"""

import csv
import json
import os
import time
import sys
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable


def wait_for_kafka(bootstrap_servers, retries=30, delay=5):
    """Wait until Kafka broker is available."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3,
            )
            print(f"[PRODUCER] Connected to Kafka at {bootstrap_servers}")
            return producer
        except NoBrokersAvailable:
            print(f"[PRODUCER] Waiting for Kafka... attempt {attempt}/{retries}")
            time.sleep(delay)
    print("[PRODUCER] ERROR: Could not connect to Kafka after all retries.")
    sys.exit(1)


def parse_float(val):
    """Safely parse a float value."""
    try:
        return float(val) if val and val.strip() else None
    except ValueError:
        return None


def parse_int(val):
    """Safely parse an integer value."""
    try:
        return int(float(val)) if val and val.strip() else None
    except ValueError:
        return None


def main():
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "flights-2018-raw")
    csv_file = os.getenv("CSV_FILE", "/data/2018.csv")
    send_interval = float(os.getenv("SEND_INTERVAL", "0.01"))

    print(f"[PRODUCER] Starting Kafka producer")
    print(f"[PRODUCER] Topic: {topic}")
    print(f"[PRODUCER] CSV: {csv_file}")
    print(f"[PRODUCER] Interval: {send_interval}s between messages")

    producer = wait_for_kafka(bootstrap_servers)

    # Column names matching the CSV header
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
                    record[col] = parse_float(val)
                elif col in int_cols:
                    record[col] = parse_int(val)
                else:
                    record[col] = val.strip() if val else None

            producer.send(topic, value=record)
            sent += 1

            if sent % 10000 == 0:
                producer.flush()
                print(f"[PRODUCER] Sent {sent:,} records...")

            time.sleep(send_interval)

    producer.flush()
    producer.close()
    print(f"[PRODUCER] Finished. Total records sent: {sent:,}")


if __name__ == "__main__":
    main()
