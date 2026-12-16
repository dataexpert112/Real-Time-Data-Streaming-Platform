import json
from datetime import datetime
from typing import Any

from jsonschema import Draft202012Validator


COMMON_SCHEMA = {
    "type": "object",
    "required": [
        "event_id",
        "event_type",
        "event_timestamp",
        "event_source",
        "correlation_id",
        "schema_version",
        "payload",
    ],
    "properties": {
        "event_id": {"type": "string", "minLength": 1},
        "event_type": {"type": "string", "minLength": 1},
        "event_timestamp": {"type": "string", "format": "date-time"},
        "event_source": {"type": "string", "minLength": 1},
        "correlation_id": {"type": "string", "minLength": 1},
        "schema_version": {"type": "string", "pattern": "^v[0-9]+$"},
        "payload": {"type": "object"},
    },
}

PAYLOAD_REQUIRED = {
    "customer": ("customer_id", "activity_type"),
    "product": ("product_id", "action_type"),
    "cart": ("cart_id", "customer_id", "action_type"),
    "order": ("order_id", "customer_id", "order_status", "total_amount"),
    "payment": ("payment_id", "order_id", "payment_status", "payment_amount"),
    "inventory": ("product_id", "warehouse_id", "available_quantity"),
    "shipment": ("shipment_id", "order_id", "shipment_status"),
}


def validate_event(event: Any) -> list[str]:
    if not isinstance(event, dict):
        return ["event must be a JSON object"]

    validator = Draft202012Validator(COMMON_SCHEMA, format_checker=None)
    errors = [error.message for error in validator.iter_errors(event)]
    if errors:
        return errors

    event_type = event["event_type"]
    if event_type not in PAYLOAD_REQUIRED:
        return [f"unsupported event_type: {event_type}"]

    missing = [
        field
        for field in PAYLOAD_REQUIRED[event_type]
        if field not in event["payload"]
    ]
    if missing:
        errors.append("missing payload fields: " + ", ".join(missing))

    try:
        datetime.fromisoformat(event["event_timestamp"].replace("Z", "+00:00"))
    except (TypeError, ValueError):
        errors.append("invalid event_timestamp")

    if event_type in {"order", "payment"}:
        amount_field = "total_amount" if event_type == "order" else "payment_amount"
        amount = event["payload"].get(amount_field)
        if not isinstance(amount, (int, float)) or amount < 0:
            errors.append(f"{amount_field} must be a non-negative number")

    if event_type == "inventory":
        quantity = event["payload"].get("available_quantity")
        if not isinstance(quantity, int) or quantity < 0:
            errors.append("available_quantity must be a non-negative integer")

    return errors


def decode_and_validate(raw: bytes | str) -> tuple[dict[str, Any] | None, list[str]]:
    try:
        event = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError) as exc:
        return None, [f"malformed JSON: {exc}"]
    return event, validate_event(event)

