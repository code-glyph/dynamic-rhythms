#!/usr/bin/env python3
"""
Generate minimal sample CSVs for storm events and outages so ingest can run
without downloading real data. Writes to dynamic-rhythms/data/.
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = REPO_ROOT / "dynamic-rhythms" / "data"


def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    # NOAA-like storm events (minimal columns)
    n_storm = 2000
    storms = pd.DataFrame({
        "EVENT_ID": [f"E{i}" for i in range(n_storm)],
        "BEGIN_DATE_TIME": pd.date_range("2022-01-01", periods=n_storm, freq="2h").strftime("%Y-%m-%d %H:%M:%S"),
        "END_DATE_TIME": pd.date_range("2022-01-01", periods=n_storm, freq="2h").strftime("%Y-%m-%d %H:%M:%S"),
        "STATE_FIPS": ([48, 22, 36] * (n_storm // 3 + 1))[:n_storm],
        "CZ_FIPS": ([29, 71, 61] * (n_storm // 3 + 1))[:n_storm],
        "EVENT_TYPE": (["Thunderstorm Wind", "Winter Storm", "Flash Flood"] * (n_storm // 3 + 1))[:n_storm],
    })
    storm_path = DATA_DIR / "storm_events_sample.csv"
    storms.to_csv(storm_path, index=False)
    print(f"Wrote {storm_path} ({len(storms)} rows)")

    # EAGLE-I-like outages (county, timestamp, customers)
    n_out = 5000
    outages = pd.DataFrame({
        "county_fips": (["48029", "48201", "22071", "36061"] * (n_out // 4 + 1))[:n_out],
        "timestamp": pd.date_range("2022-01-01", periods=n_out, freq="15min").strftime("%Y-%m-%d %H:%M:%S"),
        "customers_without_power": np.random.exponential(500, n_out).astype(int),
    })
    outage_path = DATA_DIR / "outages_sample.csv"
    outages.to_csv(outage_path, index=False)
    print(f"Wrote {outage_path} ({len(outages)} rows)")

    print("Run ingest from dynamic-rhythms dir with:")
    print("  python -m ingest.storm_producer data/storm_events_sample.csv --limit 1000")
    print("  python -m ingest.outage_producer data/outages_sample.csv --limit 2000")


if __name__ == "__main__":
    main()
