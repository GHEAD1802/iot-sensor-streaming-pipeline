# Example Kafka producer code. Not required for the local simulator.
# Install a Kafka client and run a broker before using this example.
# Portfolio note: this demonstrates integration shape only; it is not a claim
# of production Kafka operation.

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from stream_processor import simulate_events  # noqa: E402


def main() -> None:
    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        raise SystemExit("Install kafka-python to run this optional example") from exc

    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8"),
    )
    for event in simulate_events(count=20):
        producer.send("sensor-telemetry", key=event["device_id"], value=event)
    producer.flush()


if __name__ == "__main__":
    main()
