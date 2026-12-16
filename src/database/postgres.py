import os
from contextlib import contextmanager

import psycopg


@contextmanager
def postgres_connection(database: str | None = None):
    connection = psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=database or os.getenv("POSTGRES_DB", "streaming"),
        user=os.getenv("POSTGRES_USER", "streaming"),
        password=os.getenv("POSTGRES_PASSWORD", "streaming"),
    )
    try:
        yield connection
    finally:
        connection.close()
