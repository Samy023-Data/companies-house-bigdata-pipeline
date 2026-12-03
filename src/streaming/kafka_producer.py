"""Producteur Kafka diffusant des événements d'entreprises UK Companies House en JSON."""

from __future__ import annotations

import argparse
import csv
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from src.config import PipelineConfig

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def row_to_event(row: dict[str, str]) -> dict:
    """Convertit une ligne CSV Companies House en payload JSON structuré."""
    return {
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "company_number": (row.get("CompanyNumber") or "").strip(),
        "company_name": (row.get("CompanyName") or "").strip(),
        "company_status": (row.get("CompanyStatus") or "").strip(),
        "company_category": (row.get("CompanyCategory") or "").strip(),
        "country_of_origin": (row.get("CountryOfOrigin") or "").strip(),
        "incorporation_date": (row.get("IncorporationDate") or "").strip(),
        "primary_sic": (row.get("SICCode.SicText_1") or "").strip(),
        "post_town": (row.get("RegAddress.PostTown") or "").strip(),
    }


def stream_csv_to_kafka(csv_path: Path, topic: str, bootstrap_servers: str, limit: int = 100, delay: float = 0.1) -> int:
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": bootstrap_servers, "client.id": "companies-house-producer"})
    sent = 0

    def _delivery_cb(err, msg):
        if err is not None:
            logger.error("Échec d'envoi Kafka : %s", err)

    with csv_path.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if sent >= limit:
                break
            event = row_to_event(row)
            key = event["company_number"] or f"row-{sent}"
            producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
                callback=_delivery_cb,
            )
            producer.poll(0)
            sent += 1
            if delay > 0:
                time.sleep(delay)

    producer.flush()
    logger.info("%d événements envoyés sur le topic Kafka '%s'.", sent, topic)
    return sent


def main() -> None:
    cfg = PipelineConfig()
    parser = argparse.ArgumentParser(description="Diffuse des événements d'entreprises vers Kafka.")
    parser.add_argument("--csv", type=Path, default=cfg.input_csv_path)
    parser.add_argument("--topic", type=str, default=cfg.kafka_topic)
    parser.add_argument("--bootstrap", type=str, default=cfg.kafka_bootstrap_servers)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--delay", type=float, default=0.1)
    args = parser.parse_args()
    stream_csv_to_kafka(args.csv, args.topic, args.bootstrap, limit=args.limit, delay=args.delay)


if __name__ == "__main__":
    main()
