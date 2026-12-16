import os
from pathlib import Path
from typing import Any

import yaml


ROOT = Path(__file__).resolve().parents[2]


def load_config() -> dict[str, Any]:
    path = ROOT / "config" / "config.yaml"
    with path.open("r", encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    config["kafka"]["bootstrap_servers"] = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", config["kafka"]["bootstrap_servers"]
    )
    config["kafka"]["client_bootstrap_servers"] = os.getenv(
        "KAFKA_CLIENT_BOOTSTRAP_SERVERS",
        config["kafka"]["client_bootstrap_servers"],
    )
    config["storage"]["delta_base_path"] = os.getenv(
        "DELTA_BASE_PATH", config["storage"]["delta_base_path"]
    )
    config["storage"]["parquet_base_path"] = os.getenv(
        "PARQUET_BASE_PATH", config["storage"]["parquet_base_path"]
    )
    config["storage"]["checkpoint_base_path"] = os.getenv(
        "CHECKPOINT_BASE_PATH", config["storage"]["checkpoint_base_path"]
    )
    config["generator"]["events_per_second"] = int(
        os.getenv("EVENTS_PER_SECOND", config["generator"]["events_per_second"])
    )
    return config

