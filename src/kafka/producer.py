import json
import logging
from typing import Any

from kafka import KafkaProducer


class EventProducer:
    def __init__(self, bootstrap_servers: str):
        self.bootstrap_servers = bootstrap_servers
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda value: value.encode("utf-8"),
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            acks="all",
            retries=5,
            retry_backoff_ms=500,
            enable_idempotence=True,
            linger_ms=10,
        )

    @staticmethod
    def partition_key(event: dict[str, Any]) -> str:
        payload = event["payload"]
        return str(
            payload.get("customer_id")
            or payload.get("order_id")
            or payload.get("product_id")
            or payload.get("cart_id")
            or event["event_id"]
        )

    def send(self, topic: str, event: dict[str, Any]) -> None:
        future = self.producer.send(
            topic, key=self.partition_key(event), value=event
        )
        try:
            record = future.get(timeout=10)
            logging.info(
                "delivered event_id=%s topic=%s partition=%s offset=%s",
                event["event_id"],
                record.topic,
                record.partition,
                record.offset,
            )
        except Exception as exc:
            logging.exception("Kafka delivery failed for event_id=%s: %s", event["event_id"], exc)
            raise

    def flush(self) -> None:
        self.producer.flush()

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()
