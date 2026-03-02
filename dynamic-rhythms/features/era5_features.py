"""
ERA5 lead-lag meteorological features for county-level spatio-temporal forecasting.
Maps county FIPS to lat/lon (centroid), then builds lagged weather vars from ERA5
(or synthetic placeholders when ERA5 not available).
"""
from pathlib import Path
import sys

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import ERA5_CACHE_DIR, DATA_DIR


# Approximate US county centroids (subset); in production use census or shapefile
def get_county_centroids() -> pd.DataFrame:
    """Return DataFrame with county_fips, lat, lon. Placeholder: sample FIPS with rough coords."""
    # Sample FIPS -> (lat, lon) for demo; replace with full census centroid table
    samples = {
        "48029": (31.55, -97.11),   # TX
        "48201": (29.76, -95.37),   # Harris, TX
        "22071": (29.95, -90.07),   # Orleans, LA
        "36061": (40.71, -74.01),   # NYC
        "06037": (34.05, -118.25),  # LA, CA
    }
    return pd.DataFrame([
        {"county_fips": fips, "lat": lat, "lon": lon}
        for fips, (lat, lon) in samples.items()
    ])


def build_lead_lag_features(
    county_ts: pd.DataFrame,
    era5_path: Path | None = None,
    lags: list[int] = [0, 1, 2, 3, 6, 12],
    variables: list[str] = ["t2m", "tp", "wind_speed", "msl"],
) -> pd.DataFrame:
    """
    Build lead-lag meteorological features.
    county_ts: DataFrame with county_fips, timestamp (datetime), and optional target columns.
    era5_path: path to ERA5 parquet/csv (columns: lat, lon, time, t2m, tp, ...). If None, use synthetic.
    """
    county_ts = county_ts.copy()
    if "timestamp" not in county_ts.columns and "datetime" in county_ts.columns:
        county_ts["timestamp"] = pd.to_datetime(county_ts["datetime"])
    elif "timestamp" in county_ts.columns:
        county_ts["timestamp"] = pd.to_datetime(county_ts["timestamp"])

    centroids = get_county_centroids()
    if era5_path and Path(era5_path).exists():
        era5 = pd.read_parquet(era5_path) if str(era5_path).endswith("parquet") else pd.read_csv(era5_path)
        era5["time"] = pd.to_datetime(era5["time"])
    else:
        # Synthetic ERA5-like series for reproducibility without CDS download
        era5 = _synthetic_era5(county_ts, variables)

    # Merge county -> lat/lon then join era5 by nearest time (and optionally lat/lon)
    merged = county_ts.merge(centroids, on="county_fips", how="left")
    # For simplicity: one global weather series per time (no lat/lon match here)
    times = merged["timestamp"].dt.normalize().drop_duplicates()
    era5_agg = era5.groupby(era5["time"].dt.normalize())[variables].mean().reset_index()
    era5_agg = era5_agg.rename(columns={"time": "date"})

    out_rows = []
    for _, row in merged.iterrows():
        t = row["timestamp"].normalize()
        feats = {"county_fips": row["county_fips"], "timestamp": row["timestamp"]}
        for lag in lags:
            t_lag = t - pd.Timedelta(hours=6 * lag)  # 6h steps
            match = era5_agg[era5_agg["date"] == t_lag]
            if not match.empty:
                for v in variables:
                    feats[f"{v}_lag{lag}"] = match[v].iloc[0]
            else:
                for v in variables:
                    feats[f"{v}_lag{lag}"] = np.nan
        out_rows.append(feats)
    return pd.DataFrame(out_rows)


def _synthetic_era5(county_ts: pd.DataFrame, variables: list[str]) -> pd.DataFrame:
    """Generate synthetic ERA5-style series for demo (no CDS dependency)."""
    t_min = county_ts["timestamp"].min().normalize() if "timestamp" in county_ts.columns else pd.Timestamp("2020-01-01")
    t_max = county_ts["timestamp"].max().normalize() if "timestamp" in county_ts.columns else pd.Timestamp("2021-12-31")
    times = pd.date_range(t_min, t_max, freq="6h")
    np.random.seed(42)
    data = {"time": times}
    for v in variables:
        data[v] = np.random.randn(len(times)).cumsum() * 0.5 + 20
    return pd.DataFrame(data)


if __name__ == "__main__":
    # Quick test
    df = pd.DataFrame({
        "county_fips": ["48029", "48201"] * 5,
        "timestamp": pd.date_range("2021-02-01", periods=10, freq="6h"),
    })
    feats = build_lead_lag_features(df)
    print(feats.head())
