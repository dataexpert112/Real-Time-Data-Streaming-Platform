from src.validation.validator import validate_event
from src.producers.event_generator import make_event


def test_valid_order_event():
    event = make_event("order")
    assert validate_event(event) == []


def test_missing_required_field_is_invalid():
    event = make_event("payment")
    event["payload"].pop("payment_status")
    assert any("missing payload fields" in error for error in validate_event(event))


def test_negative_order_total_is_invalid():
    event = make_event("order")
    event["payload"]["total_amount"] = -1
    assert "total_amount must be a non-negative number" in validate_event(event)


def test_negative_inventory_quantity_is_invalid():
    event = make_event("inventory")
    event["payload"]["available_quantity"] = -1
    assert "available_quantity must be a non-negative integer" in validate_event(event)


def test_unsupported_event_type_is_invalid():
    event = make_event("customer")
    event["event_type"] = "unknown"
    assert validate_event(event)
