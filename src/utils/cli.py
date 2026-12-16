import argparse
import subprocess
import sys

from src.kafka.topic_manager import create_topics
from src.utils.config import load_config


def run(command: list[str]) -> int:
    return subprocess.call(command)


def main() -> None:
    parser = argparse.ArgumentParser(description="Real-Time Data Streaming Platform launcher")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("infra-up")
    sub.add_parser("infra-down")
    sub.add_parser("init-topics")
    sub.add_parser("health")
    sub.add_parser("dashboard")
    sub.add_parser("producer-all")
    sub.add_parser("producer")
    sub.add_parser("stream-all")
    sub.add_parser("stream")
    sub.add_parser("tests")
    args, extra = parser.parse_known_args()
    config = load_config()

    if args.command == "infra-up":
        raise SystemExit(run(["docker", "compose", "up", "-d", "--build"]))
    if args.command == "infra-down":
        raise SystemExit(run(["docker", "compose", "down"]))
    if args.command == "init-topics":
        created = create_topics(
            config["kafka"]["client_bootstrap_servers"], config["kafka"]
        )
        print("Initialized topics:", ", ".join(created or config["kafka"]["topics"].values()))
    elif args.command == "health":
        raise SystemExit(run([sys.executable, "-m", "src.monitoring.health"]))
    elif args.command == "dashboard":
        raise SystemExit(run(["streamlit", "run", "src/dashboard/app.py"]))
    elif args.command == "producer-all":
        raise SystemExit(run([sys.executable, "-m", "src.producers.run_producers", "--event-type", "all"]))
    elif args.command == "producer":
        raise SystemExit(run([sys.executable, "-m", "src.producers.run_producers", *extra]))
    elif args.command == "stream-all":
        raise SystemExit(run([sys.executable, "-m", "src.streaming.streaming_job", "--job", "all"]))
    elif args.command == "stream":
        raise SystemExit(run([sys.executable, "-m", "src.streaming.streaming_job", *extra]))
    elif args.command == "tests":
        raise SystemExit(run([sys.executable, "-m", "pytest", "-q", "tests"]))


if __name__ == "__main__":
    main()
