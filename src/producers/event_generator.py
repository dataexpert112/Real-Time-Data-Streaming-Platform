import random
import uuid
from datetime import datetime, timedelta, timezone
from typing import Iterator


CATEGORIES = ["Electronics", "Books", "Clothing", "Home", "Sports"]
CITIES = ["New York", "Chicago", "Seattle", "Austin", "Boston"]
PAYMENT_METHODS = ["card", "paypal", "bank_transfer", "gift_card"]
WAREHOUSES = ["WH-1", "WH-2", "WH-3"]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def envelope(event_type: str, payload: dict, source: str) -> dict:
    timestamp = datetime.now(timezone.utc)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_timestamp": timestamp.isoformat(),
        "event_source": source,
        "correlation_id": str(uuid.uuid4()),
        "schema_version": "v1",
        "payload": payload,
    }


def make_event(event_type: str) -> dict:
    customer_id = f"CUST-{random.randint(1, 500):04d}"
    order_id = f"ORD-{random.randint(1, 10000):05d}"
    product_id = f"PROD-{random.randint(1, 300):03d}"

    generators = {
        "customer": envelope("customer", {
            "customer_id": customer_id,
            "customer_name": f"Customer {customer_id}",
            "city": random.choice(CITIES),
            "registration_status": random.choice(["active", "pending", "inactive"]),
            "activity_type": random.choice(["login", "logout", "profile_update", "browse"]),
        }, "customer-service"),
        "product": envelope("product", {
            "product_id": product_id,
            "customer_id": customer_id,
            "product_name": f"Product {product_id}",
            "category": random.choice(CATEGORIES),
            "price": round(random.uniform(5, 1000), 2),
            "action_type": random.choice(["view", "search", "add_to_wishlist"]),
        }, "catalog-service"),
        "cart": envelope("cart", {
            "cart_id": f"CART-{uuid.uuid4()}",
            "customer_id": customer_id,
            "product_id": product_id,
            "quantity": random.randint(1, 5),
            "action_type": random.choice(["add", "remove", "update"]),
        }, "cart-service"),
        "order": envelope("order", {
            "order_id": order_id,
            "customer_id": customer_id,
            "order_timestamp": utc_now(),
            "order_status": random.choice(["created", "confirmed", "cancelled", "shipped"]),
            "total_amount": round(random.uniform(10, 2500), 2),
        }, "order-service"),
        "payment": envelope("payment", {
            "payment_id": f"PAY-{uuid.uuid4()}",
            "order_id": order_id,
            "payment_method": random.choice(PAYMENT_METHODS),
            "payment_status": random.choices(
                ["succeeded", "failed"], weights=[0.91, 0.09]
            )[0],
            "payment_amount": round(random.uniform(10, 2500), 2),
        }, "payment-service"),
        "inventory": envelope("inventory", {
            "product_id": product_id,
            "warehouse_id": random.choice(WAREHOUSES),
            "available_quantity": random.randint(0, 500),
            "reserved_quantity": random.randint(0, 100),
            "updated_at": utc_now(),
        }, "inventory-service"),
        "shipment": envelope("shipment", {
            "shipment_id": f"SHP-{uuid.uuid4()}",
            "order_id": order_id,
            "shipment_status": random.choice(
                ["label_created", "in_transit", "out_for_delivery", "delivered", "delayed"]
            ),
            "location": random.choice(CITIES),
            "event_timestamp": utc_now(),
        }, "shipping-service"),
    }
    return generators[event_type]


def generate_events(
    event_types: list[str] | None = None,
    duplicate_probability: float = 0.03,
    invalid_probability: float = 0.02,
    delayed_probability: float = 0.05,
) -> Iterator[dict]:
    event_types = event_types or [
        "customer", "product", "cart", "order", "payment", "inventory", "shipment"
    ]
    while True:
        event_type = random.choice(event_types)
        event = make_event(event_type)
        roll = random.random()
        if roll < invalid_probability:
            event["payload"].pop(next(iter(event["payload"])))
        elif roll < invalid_probability + delayed_probability:
            timestamp = datetime.fromisoformat(event["event_timestamp"]) - timedelta(
                minutes=random.randint(15, 90)
            )
            event["event_timestamp"] = timestamp.isoformat()
        yield event
        if random.random() < duplicate_probability:
            yield dict(event)
