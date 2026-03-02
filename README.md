# Dynamic Rhythms

End-to-end **spatio-temporal forecasting** system for power outages driven by extreme weather (NOAA storm events). Built for the ThinkOnward Dynamic Rhythms challenge.

## Overview

- **Data**: Real-time NOAA storm events and EAGLE-I power outage data (county-level, 15-minute intervals) ingested via **Kafka**.
- **Streaming**: **Spark Streaming** aggregates county-level 15-minute windows from Kafka.
- **Features**: Lead-lag meteorological features from **ERA5** (or synthetic for reproducibility).
- **Model**: **Temporal GNN** with **conformal prediction** for uncertainty-aware rare-event forecasting.
- **Analytics**: Forecasts loaded into **Snowflake**.
- **Orchestration**: **Airflow** DAGs; full stack **Docker** (ZooKeeper, Kafka, MinIO, Airflow).

## Quick Start

### 1. Start infrastructure (Kafka + Zookeeper)

```bash
docker compose up -d zookeeper kafka
```

Optional (MinIO + Airflow):

```bash
docker compose --profile full up -d
# Airflow UI: http://localhost:8080 (airflow / airflow)
```

### 2. Python environment (>= 3.10)

```bash
python -m venv .venv
source .venv/bin/activate  # or .venv\Scripts\activate on Windows
pip install -r requirements.txt
```

### 3. Ingest sample data to Kafka

Place challenge/sample CSVs in `dynamic-rhythms/data/` (e.g. `storm_events_sample.csv`, `outages_sample.csv`), then:

```bash
cd dynamic-rhythms
python -m ingest.storm_producer data/storm_events_sample.csv --limit 5000
python -m ingest.outage_producer data/outages_sample.csv --limit 10000
```

### 4. Spark Streaming (15-min county-level streams)

Use the Kafka connector that matches your Spark version (wrong version causes `NoSuchMethodError`):

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:29092
# Spark 3.5:
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  dynamic-rhythms/streaming/stream_app.py
# Spark 4.1 (e.g. Homebrew apache-spark):
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
  dynamic-rhythms/streaming/stream_app.py
```

### 5. Train model and conformal calibration

```bash
cd dynamic-rhythms
python -m models.train --data data/train.parquet --model-dir models
```

If `data/train.parquet` is missing, the trainer generates minimal synthetic data so the pipeline runs.

### 6. Load to Snowflake (optional)

Set `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, then:

```bash
python -m load_snowflake output/forecasts.parquet
```

## Project layout

```
dynamic-rhythms/
├── docker-compose.yml       # Kafka, Zookeeper, MinIO, Airflow
├── requirements.txt         # Python deps (>= 3.10)
├── README.md
├── dynamic-rhythms/
│   ├── config/settings.py   # Kafka, MinIO, Snowflake, paths
│   ├── ingest/              # Kafka producers (storms, outages)
│   ├── streaming/           # Spark Streaming app (15-min windows)
│   ├── features/            # ERA5 lead-lag feature engineering
│   ├── models/              # Temporal GNN + conformal prediction
│   ├── dags/                # Airflow DAG (dynamic_rhythms)
│   └── load_snowflake.py    # Snowflake loader
└── submission/              # Challenge submission (notebook, etc.)
```
