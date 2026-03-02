"""
Airflow DAG: orchestrate Dynamic Rhythms pipeline.
Tasks: create_topics -> ingest_storms -> ingest_outages -> (streaming runs separately or as SparkSubmit)
       -> build_features -> train_model -> predict -> load_snowflake
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

import sys
from pathlib import Path

# In Docker: app is mounted at /opt/airflow/app; locally use repo path
PROJECT_ROOT = Path("/opt/airflow/app") if Path("/opt/airflow/app").exists() else Path(__file__).resolve().parents[2]


def create_kafka_topics():
    import subprocess
    subprocess.run([
        "kafka-topics", "--bootstrap-server", "kafka:9092",
        "--create", "--if-not-exists", "--topic", "noaa.storm.events", "--partitions", "2"
    ], check=False)
    subprocess.run([
        "kafka-topics", "--bootstrap-server", "kafka:9092",
        "--create", "--if-not-exists", "--topic", "eaglei.power.outages", "--partitions", "2"
    ], check=False)


def run_ingest_storms(**context):
    sys.path.insert(0, str(PROJECT_ROOT))
    from ingest.storm_producer import produce_storm_events
    csv = (context.get("dag_run") or {}).get("conf", {}).get("storm_csv") or str(PROJECT_ROOT / "data" / "storm_events_sample.csv")
    if not Path(csv).exists():
        return  # Skip if no sample CSV
    produce_storm_events(csv, limit=5000)


def run_ingest_outages(**context):
    sys.path.insert(0, str(PROJECT_ROOT))
    from ingest.outage_producer import produce_outages
    csv = (context.get("dag_run") or {}).get("conf", {}).get("outage_csv") or str(PROJECT_ROOT / "data" / "outages_sample.csv")
    if not Path(csv).exists():
        return
    produce_outages(csv, limit=10000)


def run_features(**context):
    sys.path.insert(0, str(PROJECT_ROOT))
    import pandas as pd
    from features.era5_features import build_lead_lag_features
    path = PROJECT_ROOT / "data" / "train.parquet"
    if path.exists():
        df = pd.read_parquet(path)
    else:
        df = pd.DataFrame({
            "county_fips": ["48029", "48201"] * 100,
            "timestamp": pd.date_range("2020-01-01", periods=200, freq="6h"),
        })
    feats = build_lead_lag_features(df)
    out = PROJECT_ROOT / "data" / "features.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    feats.to_parquet(out)
    return str(out)


def run_train(**context):
    sys.path.insert(0, str(PROJECT_ROOT))
    from models.train import main as train_main
    import sys as _sys
    _sys.argv = ["train", "--data", str(PROJECT_ROOT / "data" / "train.parquet"), "--model-dir", str(PROJECT_ROOT / "models")]
    train_main()


def run_predict_and_load(**context):
    sys.path.insert(0, str(PROJECT_ROOT))
    from models.train import build_sequences
    from models.temporal_gnn import TemporalGNN, predict_with_conformal
    import torch
    import pandas as pd
    import json
    model_dir = PROJECT_ROOT / "models"
    ckpt_path = model_dir / "temporal_gnn.pt"
    if not ckpt_path.exists():
        return
    ckpt = torch.load(ckpt_path, map_location="cpu")
    with open(model_dir / "config.json") as f:
        config = json.load(f)
    df = pd.read_parquet(PROJECT_ROOT / "data" / "train.parquet")
    feature_cols = config["feature_cols"]
    X, _ = build_sequences(df, feature_cols, "target", config["seq_len"])
    if X is None or len(X) == 0:
        return
    n_pred = min(100, len(X))
    model = TemporalGNN(input_dim=X.shape[2], hidden_dim=64, num_layers=2)
    model.load_state_dict(ckpt["model_state"])
    pred_bin, pred_sev = predict_with_conformal(model, torch.from_numpy(X[-n_pred:]).float(), ckpt["threshold"], torch.device("cpu"))
    counties = df.groupby("county_fips").tail(config["seq_len"] + 1).reset_index(drop=True)["county_fips"]
    county_list = counties.unique().tolist()
    out_df = pd.DataFrame({
        "county_fips": [county_list[i % len(county_list)] for i in range(len(pred_bin))],
        "forecast_ts": pd.Timestamp.now(),
        "pred_outage": pred_bin,
        "pred_severity": pred_sev.flatten(),
    })
    out_path = PROJECT_ROOT / "output" / "forecasts.parquet"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_df.to_parquet(out_path)
    from load_snowflake import load_forecasts_to_snowflake
    load_forecasts_to_snowflake(out_path)


with DAG(
    dag_id="dynamic_rhythms",
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    schedule_interval=timedelta(hours=6),
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["dynamic-rhythms", "forecasting"],
) as dag:
    create_topics = PythonOperator(task_id="create_kafka_topics", python_callable=create_kafka_topics)
    ingest_storms = PythonOperator(task_id="ingest_storms", python_callable=run_ingest_storms)
    ingest_outages = PythonOperator(task_id="ingest_outages", python_callable=run_ingest_outages)
    build_features = PythonOperator(task_id="build_features", python_callable=run_features)
    train_model = PythonOperator(task_id="train_model", python_callable=run_train)
    predict_load = PythonOperator(task_id="predict_and_load_snowflake", python_callable=run_predict_and_load)

    create_topics >> [ingest_storms, ingest_outages]
    [ingest_storms, ingest_outages] >> build_features >> train_model >> predict_load
