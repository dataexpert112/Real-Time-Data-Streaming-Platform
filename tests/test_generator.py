from src.producers.event_generator import make_event
from src.validation.validator import validate_event


def test_all_event_types_have_common_metadata():
    for event_type in ("customer", "product", "cart", "order", "payment", "inventory", "shipment"):
        event = make_event(event_type)
        assert event["event_type"] == event_type
        assert event["event_id"]
        assert event["event_timestamp"]
        assert event["correlation_id"]
        assert event["schema_version"] == "v1"
        assert validate_event(event) == []
