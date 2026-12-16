from decimal import Decimal

from pyspark.sql import DataFrame

from src.database.postgres import postgres_connection


UPSERT = {
    "orders": """
        INSERT INTO orders (event_id, order_id, customer_id, order_timestamp, order_status, total_amount)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (event_id) DO UPDATE SET
          order_status=EXCLUDED.order_status,
          total_amount=EXCLUDED.total_amount,
          processed_at=NOW()
    """,
    "payments": """
        INSERT INTO payments (event_id,payment_id,order_id,payment_method,payment_status,payment_amount,event_timestamp)
        VALUES (%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (event_id) DO UPDATE SET
          payment_status=EXCLUDED.payment_status,
          processed_at=NOW()
    """,
    "inventory_updates": """
        INSERT INTO inventory_updates (event_id,product_id,warehouse_id,available_quantity,reserved_quantity,event_timestamp)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (event_id) DO UPDATE SET
          available_quantity=EXCLUDED.available_quantity,
          reserved_quantity=EXCLUDED.reserved_quantity,
          processed_at=NOW()
    """,
    "shipment_events": """
        INSERT INTO shipment_events (event_id,shipment_id,order_id,shipment_status,location,event_timestamp)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (event_id) DO UPDATE SET
          shipment_status=EXCLUDED.shipment_status,
          location=EXCLUDED.location,
          processed_at=NOW()
    """,
}


def write_postgres_table(table_name: str, rows: list[tuple]):
    with postgres_connection() as connection:
        with connection.cursor() as cursor:
            cursor.executemany(UPSERT[table_name], rows)
        connection.commit()


def foreach_postgres(table_name: str):
    def write(batch_df: DataFrame, batch_id: int):
        rows = []
        for row in batch_df.collect():
            values = tuple(row)
            rows.append(tuple(float(v) if isinstance(v, Decimal) else v for v in values))
        if rows:
            write_postgres_table(table_name, rows)
    return write
