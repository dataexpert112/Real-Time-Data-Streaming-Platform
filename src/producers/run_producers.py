import argparse
import logging
import time

from src.kafka.producer import EventProducer
from src.producers.event_generator import generate_events
from src.utils.config import load_config


TOPIC_BY_TYPE = {
    "customer": "customer",
    "product": "product",
    "cart": "cart",
    "order": "order",
    "payment": "payment",
    "inventory": "inventory",
    "shipment": "shipment",
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--event-type", choices=["all", *TOPIC_BY_TYPE.keys()], default="all")
    parser.add_argument("--rate", type=float, default=None)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = load_config()
    rate = args.rate if args.rate is not None else config["generator"]["events_per_second"]
    types = list(TOPIC_BY_TYPE) if args.event_type == "all" else [args.event_type]
    producer = EventProducer(config["kafka"]["client_bootstrap_servers"])
    interval = 1 / rate if rate > 0 else 1

    try:
        for event in generate_events(event_types=types):
            topic_name = config["kafka"]["topics"][TOPIC_BY_TYPE[event["event_type"]]]
            producer.send(topic_name, event)
            time.sleep(interval)
    except KeyboardInterrupt:
        logging.info("Stopping event producer")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
