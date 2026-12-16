import socket

import psycopg


def tcp_reachable(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=2):
            return True
    except OSError:
        return False


def postgres_reachable() -> bool:
    try:
        with psycopg.connect(
            host="localhost",
            port=5432,
            dbname="streaming",
            user="streaming",
            password="streaming",
            connect_timeout=2,
        ):
            return True
    except Exception:
        return False


def main() -> None:
    checks = {
        "kafka": tcp_reachable("localhost", 9092),
        "postgres": postgres_reachable(),
        "kafka_ui": tcp_reachable("localhost", 8080),
        "grafana": tcp_reachable("localhost", 3000),
    }
    for name, healthy in checks.items():
        print(f"{name}: {'healthy' if healthy else 'unhealthy'}")
    raise SystemExit(0 if all(checks.values()) else 1)


if __name__ == "__main__":
    main()
