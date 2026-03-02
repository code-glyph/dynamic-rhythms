"""
Load forecast outputs (and/or aggregated stream results) into Snowflake for analytics.
Expects SNOWFLAKE_* env vars or config. Writes to DYNAMIC_RHYTHMS.FORECASTS.
"""
import os
import sys
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import (
    SNOWFLAKE_ACCOUNT,
    SNOWFLAKE_USER,
    SNOWFLAKE_PASSWORD,
    SNOWFLAKE_WAREHOUSE,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_SCHEMA,
)


def load_forecasts_to_snowflake(parquet_path: str | Path) -> None:
    """Read forecasts parquet and write to Snowflake table FORECASTS."""
    if not SNOWFLAKE_ACCOUNT or not SNOWFLAKE_USER or not SNOWFLAKE_PASSWORD:
        print("Snowflake credentials not set; skipping load. Set SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD.")
        return
    try:
        from snowflake.connector import connect
    except ImportError:
        print("Install snowflake-connector-python to load to Snowflake.")
        return

    df = pd.read_parquet(parquet_path)
    conn = connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
    )
    # Create table if not exists (simplified)
    conn.cursor().execute(f"""
        CREATE TABLE IF NOT EXISTS {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.FORECASTS (
            county_fips VARCHAR,
            forecast_ts TIMESTAMP_NTZ,
            pred_outage NUMBER,
            pred_severity FLOAT,
            created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        )
    """)
    # Use write_pandas or row-by-row insert
    from snowflake.connector.pandas_tools import write_pandas
    df_rename = df.rename(columns={
        col: col.upper().replace(".", "_") for col in df.columns
    })
    if "forecast_ts" not in df_rename.columns and "timestamp" in df_rename.columns:
        df_rename["FORECAST_TS"] = df_rename["timestamp"]
    write_pandas(conn, df_rename, table_name="FORECASTS", schema=SNOWFLAKE_SCHEMA, database=SNOWFLAKE_DATABASE, auto_create_table=False)
    conn.close()
    print(f"Loaded {len(df)} rows to Snowflake {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.FORECASTS")


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("parquet", nargs="?", default=str(PROJECT_ROOT / "output" / "forecasts.parquet"))
    args = p.parse_args()
    load_forecasts_to_snowflake(args.parquet)
