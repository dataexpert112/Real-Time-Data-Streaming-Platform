import json
import logging
import signal
from typing import Callable

from kafka import KafkaConsumer

from src.validation.validator import decode_and_validate


class BaseConsumer:
    def __init__(
        self,
        bootstrap_servers: str,
        topics: list[str],
        group_id: str,
    ):
        self.consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            consumer_timeout_ms=-1,
            value_deserializer=lambda raw: raw,
        )
        self.running = True
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, *_):
        self.running = False

    def consume(
        self,
        dlq_topic: str,
        producer,
        processor: Callable[[dict], None],
    ) -> None:
        for message in self.consumer:
            if not self.running:
                break
            event, errors = decode_and_validate(message.value)
            if event is None or errors:
                failed = {
                    "event_id": event.get("event_id") if event else None,
                    "source_topic": message.topic,
                    "original_payload": message.value.decode("utf-8", errors="replace"),
                    "errors": errors,
                    "retry_count": 0,
                    "processing_timestamp": __import__("datetime").datetime.now(
                        __import__("datetime").timezone.utc
                    ).isoformat(),
                }
                producer.send(dlq_topic, failed)
            else:
                try:
                    processor(event)
                except Exception as exc:
                    logging.exception("Processor failed: %s", exc)
            self.consumer.commit()
        self.consumer.close()
