"""
Produce EAGLE-I power outage records to Kafka.
Expects county-level 15-minute data: fips/county/state, timestamp, customers_without_power.
"""
import json
import logging
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config.settings import KAFKA_BOOTSTRAP_SERVERS, TOPIC_POWER_OUTAGES

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def produce_outages(csv_path: str, limit: int | None = None) -> None:
    """Read outage CSV and produce each row as JSON to Kafka."""
    try:
        from kafka import KafkaProducer
    except ImportError:
        logger.error("Install kafka-python: pip install kafka-python")
        raise

    df = pd.read_csv(csv_path, nrows=limit)
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]
    # Expect columns like: fips or county_fips, timestamp/datetime, customers_without_power/customers_affected
    df = df.dropna(axis=1, how="all")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
    )
    sent = 0
    for _, row in df.iterrows():
        msg = row.dropna().astype(str).to_dict()
        producer.send(TOPIC_POWER_OUTAGES, value=msg)
        sent += 1
        if sent % 5000 == 0:
            logger.info("Produced %s outage records", sent)
    producer.flush()
    logger.info("Produced %s outage records to %s", sent, TOPIC_POWER_OUTAGES)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("csv_path", help="Path to power outage CSV")
    parser.add_argument("--limit", type=int, default=None, help="Max rows to send")
    args = parser.parse_args()
    produce_outages(args.csv_path, args.limit)
