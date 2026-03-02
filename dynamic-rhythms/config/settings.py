"""
Central config for Dynamic Rhythms pipeline.
Kafka, MinIO, Snowflake, and paths.
"""
import os
from pathlib import Path

# Paths
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
MODEL_DIR = PROJECT_ROOT / "models"
OUTPUT_DIR = PROJECT_ROOT / "output"

# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC_STORM_EVENTS = os.getenv("TOPIC_STORM_EVENTS", "noaa.storm.events")
TOPIC_POWER_OUTAGES = os.getenv("TOPIC_POWER_OUTAGES", "eaglei.power.outages")

# MinIO (S3-compatible)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET_RAW = os.getenv("MINIO_BUCKET_RAW", "dynamic-rhythms-raw")
MINIO_BUCKET_FEATURES = os.getenv("MINIO_BUCKET_FEATURES", "dynamic-rhythms-features")

# Snowflake (optional; set for load step)
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT", "")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER", "")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD", "")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "DYNAMIC_RHYTHMS")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "FORECASTS")

# Stream window (minutes)
STREAM_WINDOW_MINUTES = 15

# ERA5 / Weather (CDS or WeatherBench2)
ERA5_CACHE_DIR = DATA_DIR / "era5"
