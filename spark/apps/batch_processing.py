"""
=============================================================================
BATCH LAYER - Spark Job: Historical Flight Data Processing (2017)
=============================================================================
Loads raw CSV from local storage, cleans data, computes KPIs,
converts to Parquet on HDFS, and writes aggregated results to ClickHouse.
=============================================================================
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, DateType
)


def create_spark_session():
    """Create Spark session with HDFS and ClickHouse support."""
    return (
        SparkSession.builder
        .appName("FlightBatchProcessing")
        .master("spark://spark-master:7077")
        .config("spark.jars.packages",
                "com.github.housepower:clickhouse-native-jdbc-shaded:2.7.1")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def get_schema():
    """Define explicit schema for flight CSV data."""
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
        StructField("_unnamed", StringType(), True),
    ])


def clean_data(df):
    """Clean and transform raw flight data."""
    df_clean = (
        df
        .drop("_unnamed")
        .withColumn("FL_DATE", F.to_date(F.col("FL_DATE"), "yyyy-MM-dd"))
        .withColumn("YEAR", F.year("FL_DATE"))
        .withColumn("MONTH", F.month("FL_DATE"))
        .withColumn("DAY_OF_MONTH", F.dayofmonth("FL_DATE"))
        .withColumn("DAY_OF_WEEK", F.dayofweek("FL_DATE"))
        # Fill missing numeric delays with 0
        .fillna(0, subset=[
            "DEP_DELAY", "ARR_DELAY", "CARRIER_DELAY",
            "WEATHER_DELAY", "NAS_DELAY", "SECURITY_DELAY",
            "LATE_AIRCRAFT_DELAY", "TAXI_IN", "TAXI_OUT"
        ])
        # Flag: was the flight cancelled?
        .withColumn("IS_CANCELLED", F.when(F.col("CANCELLED") == 1.0, 1).otherwise(0))
        # Flag: was the flight delayed (>15 min)?
        .withColumn("IS_DELAYED", F.when(F.col("ARR_DELAY") > 15, 1).otherwise(0))
    )
    return df_clean


def compute_monthly_kpis(df):
    """Compute key KPIs aggregated by year/month."""
    return (
        df.groupBy("YEAR", "MONTH")
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("IS_CANCELLED").alias("total_cancelled"),
            F.sum("IS_DELAYED").alias("total_delayed"),
            F.avg("ARR_DELAY").alias("avg_arr_delay"),
            F.avg("DEP_DELAY").alias("avg_dep_delay"),
            F.avg("DISTANCE").alias("avg_distance"),
            F.avg("AIR_TIME").alias("avg_air_time"),
            # Cancellation rate
            (F.sum("IS_CANCELLED") / F.count("*") * 100).alias("cancellation_rate"),
            # Delay rate
            (F.sum("IS_DELAYED") / F.count("*") * 100).alias("delay_rate"),
            # Delay breakdown averages
            F.avg("CARRIER_DELAY").alias("avg_carrier_delay"),
            F.avg("WEATHER_DELAY").alias("avg_weather_delay"),
            F.avg("NAS_DELAY").alias("avg_nas_delay"),
            F.avg("SECURITY_DELAY").alias("avg_security_delay"),
            F.avg("LATE_AIRCRAFT_DELAY").alias("avg_late_aircraft_delay"),
        )
        .orderBy("YEAR", "MONTH")
    )


def compute_airport_kpis(df):
    """Compute KPIs per origin airport."""
    return (
        df.groupBy("YEAR", "MONTH", "ORIGIN")
        .agg(
            F.count("*").alias("total_flights"),
            F.sum("IS_CANCELLED").alias("total_cancelled"),
            F.sum("IS_DELAYED").alias("total_delayed"),
            F.avg("ARR_DELAY").alias("avg_arr_delay"),
            F.avg("DEP_DELAY").alias("avg_dep_delay"),
            (F.sum("IS_CANCELLED") / F.count("*") * 100).alias("cancellation_rate"),
            (F.sum("IS_DELAYED") / F.count("*") * 100).alias("delay_rate"),
        )
        .orderBy("YEAR", "MONTH", "ORIGIN")
    )


def compute_carrier_kpis(df):
    """Compute KPIs per carrier."""
    return (
        df.groupBy("YEAR", "MONTH", "OP_CARRIER")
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
        .orderBy("YEAR", "MONTH", "OP_CARRIER")
    )


def compute_route_kpis(df):
    """Compute KPIs per air corridor (route)."""
    return (
        df.groupBy("YEAR", "MONTH", "ORIGIN", "DEST")
        .agg(
            F.count("*").alias("total_flights"),
            F.avg("ARR_DELAY").alias("avg_arr_delay"),
            F.avg("AIR_TIME").alias("avg_air_time"),
            F.avg("DISTANCE").alias("avg_distance"),
            (F.sum("IS_DELAYED") / F.count("*") * 100).alias("delay_rate"),
            # Efficiency = actual air time / scheduled elapsed time
            (F.avg("AIR_TIME") / F.avg("CRS_ELAPSED_TIME") * 100).alias("efficiency_pct"),
        )
        .orderBy("YEAR", "MONTH", "ORIGIN", "DEST")
    )


def write_to_clickhouse(df, table_name):
    """Write a Spark DataFrame to ClickHouse via JDBC."""
    (
        df.write
        .format("jdbc")
        .option("driver", "com.github.housepower.jdbc.ClickHouseDriver")
        .option("url", "jdbc:clickhouse://clickhouse:9000/flights")
        .option("dbtable", table_name)
        .option("batchsize", "50000")
        .option("isolationLevel", "NONE")
        .mode("append")
        .save()
    )


def main():
    spark = create_spark_session()
    print("=" * 60)
    print("  BATCH LAYER - Processing 2017 Historical Flight Data")
    print("=" * 60)

    # ── 1. Load raw CSV ──────────────────────────────────────
    schema = get_schema()
    raw_df = (
        spark.read
        .option("header", "true")
        .schema(schema)
        .csv("hdfs://namenode:9000/datalake/flights/raw/2017.csv")
    )
    row_count = raw_df.count()
    print(f"[BATCH] Loaded {row_count:,} raw records from 2017.csv")

    # ── 2. Clean data ────────────────────────────────────────
    clean_df = clean_data(raw_df)
    clean_df.cache()
    print(f"[BATCH] Cleaned data: {clean_df.count():,} records")

    # ── 3. Write Parquet to HDFS (Data Lake) ─────────────────
    (
        clean_df.write
        .mode("overwrite")
        .partitionBy("YEAR", "MONTH")
        .parquet("hdfs://namenode:9000/datalake/flights/historical")
    )
    print("[BATCH] Parquet written to HDFS: /datalake/flights/historical")

    # ── 4. Compute & store KPIs ──────────────────────────────
    monthly_kpis = compute_monthly_kpis(clean_df)
    airport_kpis = compute_airport_kpis(clean_df)
    carrier_kpis = compute_carrier_kpis(clean_df)
    route_kpis = compute_route_kpis(clean_df)

    print("[BATCH] Writing KPIs to ClickHouse...")
    write_to_clickhouse(monthly_kpis, "batch_monthly_kpis")
    write_to_clickhouse(airport_kpis, "batch_airport_kpis")
    write_to_clickhouse(carrier_kpis, "batch_carrier_kpis")
    write_to_clickhouse(route_kpis, "batch_route_kpis")

    print("[BATCH] All KPIs written to ClickHouse ✓")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
