"""
=============================================================================
SPEED LAYER - Spark Structured Streaming: Real-Time 2018 Flight Processing
=============================================================================
Consumes flight records from Kafka topic 'flights-2018-raw',
performs sliding window aggregations, and writes results to ClickHouse.
=============================================================================
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType
)


def create_spark_session():
    """Create Spark session with Kafka + ClickHouse support."""
    return (
        SparkSession.builder
        .appName("FlightSpeedLayer")
        .master("spark://spark-master:7077")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
                "com.github.housepower:clickhouse-native-jdbc-shaded:2.7.1")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def get_flight_schema():
    """Schema matching the JSON records produced by kafka-producer."""
    return StructType([
        StructField("FL_DATE", StringType(), True),
        StructField("OP_CARRIER", StringType(), True),
        StructField("OP_CARRIER_FL_NUM", IntegerType(), True),
        StructField("ORIGIN", StringType(), True),
        StructField("DEST", StringType(), True),
        StructField("CRS_DEP_TIME", IntegerType(), True),
        StructField("DEP_TIME", FloatType(), True),
        StructField("DEP_DELAY", FloatType(), True),
        StructField("TAXI_OUT", FloatType(), True),
        StructField("WHEELS_OFF", FloatType(), True),
        StructField("WHEELS_ON", FloatType(), True),
        StructField("TAXI_IN", FloatType(), True),
        StructField("CRS_ARR_TIME", IntegerType(), True),
        StructField("ARR_TIME", FloatType(), True),
        StructField("ARR_DELAY", FloatType(), True),
        StructField("CANCELLED", FloatType(), True),
        StructField("CANCELLATION_CODE", StringType(), True),
        StructField("DIVERTED", FloatType(), True),
        StructField("CRS_ELAPSED_TIME", FloatType(), True),
        StructField("ACTUAL_ELAPSED_TIME", FloatType(), True),
        StructField("AIR_TIME", FloatType(), True),
        StructField("DISTANCE", FloatType(), True),
        StructField("CARRIER_DELAY", FloatType(), True),
        StructField("WEATHER_DELAY", FloatType(), True),
        StructField("NAS_DELAY", FloatType(), True),
        StructField("SECURITY_DELAY", FloatType(), True),
        StructField("LATE_AIRCRAFT_DELAY", FloatType(), True),
    ])


def write_batch_to_clickhouse(df, epoch_id, table_name):
    """foreachBatch sink – write each micro-batch to ClickHouse."""
    if df.count() == 0:
        return
    (
        df.write
        .format("jdbc")
        .option("driver", "com.github.housepower.jdbc.ClickHouseDriver")
        .option("url", "jdbc:clickhouse://clickhouse:9000/flights")
        .option("dbtable", table_name)
        .option("batchsize", "10000")
        .option("isolationLevel", "NONE")
        .mode("append")
        .save()
    )


def main():
    spark = create_spark_session()
    print("=" * 60)
    print("  SPEED LAYER - Real-Time Flight Stream Processing (2018)")
    print("=" * 60)

    schema = get_flight_schema()

    # ── 1. Read from Kafka ───────────────────────────────────
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "flights-2018-raw")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # ── 2. Parse JSON payload ────────────────────────────────
    flights = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .withColumn("FL_DATE", F.to_date("FL_DATE", "yyyy-MM-dd"))
        .withColumn("event_time", F.to_timestamp("FL_DATE"))
        .withColumn("YEAR", F.year("FL_DATE"))
        .withColumn("MONTH", F.month("FL_DATE"))
        .fillna(0, subset=["DEP_DELAY", "ARR_DELAY", "CANCELLED"])
        .withColumn("IS_CANCELLED", F.when(F.col("CANCELLED") == 1.0, 1).otherwise(0))
        .withColumn("IS_DELAYED", F.when(F.col("ARR_DELAY") > 15, 1).otherwise(0))
    )

    # ── 3. Windowed aggregation: monthly by airport ──────────
    airport_agg = (
        flights
        .withWatermark("event_time", "1 day")
        .groupBy(
            F.window("event_time", "30 days", "1 day"),
            "YEAR", "MONTH", "ORIGIN"
        )
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("IS_CANCELLED").alias("total_cancelled"),
            F.sum("IS_DELAYED").alias("total_delayed"),
            F.avg("ARR_DELAY").alias("avg_arr_delay"),
            F.avg("DEP_DELAY").alias("avg_dep_delay"),
            (F.sum("IS_CANCELLED") / F.count("*") * 100).alias("cancellation_rate"),
            (F.sum("IS_DELAYED") / F.count("*") * 100).alias("delay_rate"),
        )
        .select(
            "YEAR", "MONTH", "ORIGIN",
            "total_flights", "total_cancelled", "total_delayed",
            "avg_arr_delay", "avg_dep_delay",
            "cancellation_rate", "delay_rate"
        )
    )

    # ── 4. Windowed aggregation: monthly by carrier ──────────
    carrier_agg = (
        flights
        .withWatermark("event_time", "1 day")
        .groupBy(
            F.window("event_time", "30 days", "1 day"),
            "YEAR", "MONTH", "OP_CARRIER"
        )
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("IS_CANCELLED").alias("total_cancelled"),
            F.sum("IS_DELAYED").alias("total_delayed"),
            F.avg("ARR_DELAY").alias("avg_arr_delay"),
            F.avg("DEP_DELAY").alias("avg_dep_delay"),
            (F.sum("IS_CANCELLED") / F.count("*") * 100).alias("cancellation_rate"),
            (F.sum("IS_DELAYED") / F.count("*") * 100).alias("delay_rate"),
            F.avg("DISTANCE").alias("avg_distance"),
        )
        .select(
            "YEAR", "MONTH", "OP_CARRIER",
            "total_flights", "total_cancelled", "total_delayed",
            "avg_arr_delay", "avg_dep_delay",
            "cancellation_rate", "delay_rate", "avg_distance"
        )
    )

    # ── 5. Windowed aggregation: monthly totals ──────────────
    monthly_agg = (
        flights
        .withWatermark("event_time", "1 day")
        .groupBy(
            F.window("event_time", "30 days", "1 day"),
            "YEAR", "MONTH"
        )
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("IS_CANCELLED").alias("total_cancelled"),
            F.sum("IS_DELAYED").alias("total_delayed"),
            F.avg("ARR_DELAY").alias("avg_arr_delay"),
            F.avg("DEP_DELAY").alias("avg_dep_delay"),
            F.avg("DISTANCE").alias("avg_distance"),
            F.avg("AIR_TIME").alias("avg_air_time"),
            (F.sum("IS_CANCELLED") / F.count("*") * 100).alias("cancellation_rate"),
            (F.sum("IS_DELAYED") / F.count("*") * 100).alias("delay_rate"),
        )
        .select(
            "YEAR", "MONTH",
            "total_flights", "total_cancelled", "total_delayed",
            "avg_arr_delay", "avg_dep_delay", "avg_distance", "avg_air_time",
            "cancellation_rate", "delay_rate"
        )
    )

    # ── 6. Start streaming queries ───────────────────────────
    q_airport = (
        airport_agg.writeStream
        .outputMode("update")
        .foreachBatch(
            lambda df, eid: write_batch_to_clickhouse(df, eid, "speed_airport_kpis")
        )
        .option("checkpointLocation", "/tmp/checkpoint/airport")
        .trigger(processingTime="30 seconds")
        .start()
    )

    q_carrier = (
        carrier_agg.writeStream
        .outputMode("update")
        .foreachBatch(
            lambda df, eid: write_batch_to_clickhouse(df, eid, "speed_carrier_kpis")
        )
        .option("checkpointLocation", "/tmp/checkpoint/carrier")
        .trigger(processingTime="30 seconds")
        .start()
    )

    q_monthly = (
        monthly_agg.writeStream
        .outputMode("update")
        .foreachBatch(
            lambda df, eid: write_batch_to_clickhouse(df, eid, "speed_monthly_kpis")
        )
        .option("checkpointLocation", "/tmp/checkpoint/monthly")
        .trigger(processingTime="30 seconds")
        .start()
    )

    print("[SPEED] Streaming queries started – waiting for termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
