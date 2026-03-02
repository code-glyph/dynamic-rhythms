"""
Spark Streaming job: consume storm events and power outages from Kafka,
aggregate to county-level 15-minute intervals, write to MinIO/parquet or console.

Run (package must match your Spark version):
  Spark 3.5:  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 stream_app.py
  Spark 4.1:  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 stream_app.py
"""
import os
import sys
from pathlib import Path

# Project config (set via env or defaults)
PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC_STORMS = os.getenv("TOPIC_STORM_EVENTS", "noaa.storm.events")
TOPIC_OUTAGES = os.getenv("TOPIC_POWER_OUTAGES", "eaglei.power.outages")
WINDOW_MINUTES = int(os.getenv("STREAM_WINDOW_MINUTES", "15"))
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/tmp/dynamic-rhythms-checkpoint")
OUTPUT_PATH = os.getenv("STREAM_OUTPUT_PATH", "")  # e.g. s3a://bucket/streams/


def main():
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

    spark = (
        SparkSession.builder.appName("DynamicRhythmsStream")
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Schema for storm events (subset)
    storm_schema = (
        StructType()
        .add("EVENT_ID", StringType())
        .add("BEGIN_DATE_TIME", StringType())
        .add("END_DATE_TIME", StringType())
        .add("STATE_FIPS", StringType())
        .add("CZ_FIPS", StringType())
        .add("EVENT_TYPE", StringType())
        .add("DAMAGE_PROPERTY", StringType())
        .add("DAMAGE_CROPS", StringType())
    )

    # Storm events stream
    storms = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_STORMS)
        .option("startingOffsets", "earliest")
        .load()
    )
    storms_df = storms.select(
        F.col("value").cast("string"),
        F.col("timestamp").alias("kafka_ts"),
    ).select(
        F.from_json(F.col("value"), storm_schema).alias("parsed"),
        F.col("kafka_ts"),
    ).select("parsed.*", "kafka_ts").withColumn(
        "event_ts",
        F.coalesce(
            F.to_timestamp(F.col("BEGIN_DATE_TIME"), "yyyy-MM-dd HH:mm:ss"),
            F.col("kafka_ts"),
        ),
    ).withColumn(
        "county_fips",
        F.concat(F.lpad(F.col("STATE_FIPS"), 2, "0"), F.lpad(F.col("CZ_FIPS"), 3, "0")),
    ).withWatermark("event_ts", "10 minutes")

    storms_agg = (
        storms_df.groupBy("county_fips", F.window(F.col("event_ts"), f"{WINDOW_MINUTES} minutes"))
        .agg(
            F.count("*").alias("storm_event_count"),
            F.approx_count_distinct("EVENT_TYPE").alias("event_type_count"),
        )
        .withColumn("source", F.lit("noaa_storm"))
    )

    # Outages stream (flexible schema: fips, timestamp, customers)
    outages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_OUTAGES)
        .option("startingOffsets", "earliest")
        .load()
    )
    outages_df = (
        outages.select(F.col("value").cast("string").alias("json_str"), F.col("timestamp").alias("kafka_ts"))
        .withColumn("county_fips", F.coalesce(F.get_json_object(F.col("json_str"), "$.county_fips"), F.get_json_object(F.col("json_str"), "$.fips")))
        .withColumn("ts_str", F.coalesce(F.get_json_object(F.col("json_str"), "$.timestamp"), F.get_json_object(F.col("json_str"), "$.datetime")))
        .withColumn("event_ts", F.coalesce(F.to_timestamp(F.col("ts_str")), F.col("kafka_ts")))
        .filter(F.col("county_fips").isNotNull())
        .withWatermark("event_ts", "10 minutes")
    )
    outages_agg = (
        outages_df.groupBy("county_fips", F.window(F.col("event_ts"), f"{WINDOW_MINUTES} minutes"))
        .agg(F.count("*").alias("outage_record_count"))
        .withColumn("source", F.lit("eaglei_outage"))
    )

    # Union and write
    if OUTPUT_PATH and OUTPUT_PATH.startswith("s3"):
        storms_agg.writeStream.outputMode("append").format("parquet").option("path", OUTPUT_PATH + "storms").option("checkpointLocation", CHECKPOINT + "/storms").start()
        outages_agg.writeStream.outputMode("append").format("parquet").option("path", OUTPUT_PATH + "outages").option("checkpointLocation", CHECKPOINT + "/outages").start()
    else:
        storms_agg.writeStream.outputMode("append").format("console").option("truncate", False).start()
        outages_agg.writeStream.outputMode("append").format("console").option("truncate", False).start()

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
