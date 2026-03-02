"""
Produce NOAA storm event records to Kafka.
Reads from local CSV (or download script output) and streams to noaa.storm.events.
Schema: EVENT_ID, BEGIN_DATE_TIME, END_DATE_TIME, STATE_FIPS, CZ_FIPS, EVENT_TYPE, ...
"""
import json
import logging
import sys
from pathlib import Path

import pandas as pd

# Add project root
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config.settings import KAFKA_BOOTSTRAP_SERVERS, TOPIC_STORM_EVENTS

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def produce_storm_events(csv_path: str, limit: int | None = None) -> None:
    """Read storm events CSV and produce each row as JSON to Kafka."""
    csv_path = Path(csv_path)
    if not csv_path.exists():
        logger.warning("CSV not found: %s. Create sample with: python -m scripts.generate_sample_data", csv_path)
        return
    try:
        from kafka import KafkaProducer
        from kafka.errors import NoBrokersAvailable
    except ImportError:
        logger.error("Install kafka-python: pip install kafka-python")
        raise

    df = pd.read_csv(csv_path, nrows=limit)
    # Normalize column names (NOAA CSVs may have spaces)
    df.columns = [c.strip().upper().replace(" ", "_") for c in df.columns]
    # Drop completely null columns for smaller payloads
    df = df.dropna(axis=1, how="all")

    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        )
    except NoBrokersAvailable:
        logger.warning(
            "Kafka not available at %s. Start with: docker compose up -d zookeeper kafka",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        return
    sent = 0
    for _, row in df.iterrows():
        msg = row.dropna().astype(str).to_dict()
        producer.send(TOPIC_STORM_EVENTS, value=msg)
        sent += 1
        if sent % 1000 == 0:
            logger.info("Produced %s storm event records", sent)
    producer.flush()
    logger.info("Produced %s storm event records to %s", sent, TOPIC_STORM_EVENTS)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("csv_path", help="Path to storm events CSV (or gzip)")
    parser.add_argument("--limit", type=int, default=None, help="Max rows to send")
    args = parser.parse_args()
    produce_storm_events(args.csv_path, args.limit)
