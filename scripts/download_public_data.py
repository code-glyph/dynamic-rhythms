#!/usr/bin/env python3
"""
Download public data for Dynamic Rhythms (do not include challenge-provided datasets).
- NOAA Storm Events: NCEI CSV (one year example)
- EAGLE-I: reference OSTI/ORNL; placeholder for URL if public
- ERA5: CDS or WeatherBench2; script documents how to obtain
"""
import argparse
import urllib.request
from pathlib import Path

# NOAA Storm Events (example: 2023 details)
NOAA_BASE = "https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/"
# EAGLE-I: participants obtain from challenge or ORNL/OSTI per data use agreement


def download_noaa_storm_events(year: int, out_dir: Path) -> Path:
    """Download one year of storm events details (gzip CSV)."""
    # File naming: StormEvents_details-ftp_v1.0_dYYYY_*.csv.gz
    url = f"{NOAA_BASE}StormEvents_details-ftp_v1.0_d{year}_20231017.csv.gz"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"StormEvents_details_{year}.csv.gz"
    try:
        urllib.request.urlretrieve(url, out_path)
        return out_path
    except Exception as e:
        print(f"NOAA download failed: {e}. Try alternate URL or year.")
        return None


def main():
    p = argparse.ArgumentParser(description="Download public data for Dynamic Rhythms")
    p.add_argument("--out-dir", type=Path, default=Path("dynamic-rhythms/data"))
    p.add_argument("--year", type=int, default=2023)
    args = p.parse_args()
    path = download_noaa_storm_events(args.year, args.out_dir)
    if path:
        print(f"Saved to {path}")
    print("EAGLE-I outage data: obtain from challenge or ORNL EAGLE-I/OSTI.")
    print("ERA5: register at Copernicus CDS or use WeatherBench2; see README.")


if __name__ == "__main__":
    main()
