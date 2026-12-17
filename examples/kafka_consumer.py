# Example Kafka consumer code. Not required for the local simulator.
# It batches messages and passes them to the same stream-processing logic.

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from stream_processor import process_stream  # noqa: E402


def main() -> None:
    try:
        from kafka import KafkaConsumer
    except ImportError as exc:
        raise SystemExit("Install kafka-python to run this optional example") from exc

    consumer = KafkaConsumer(
        "sensor-telemetry",
        bootstrap_servers=["localhost:9092"],
        group_id="sensor-stream-demo",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        consumer_timeout_ms=5000,
    )
    batch = [message.value for message in consumer]
    print(json.dumps(process_stream(batch), indent=2))


if __name__ == "__main__":
    main()
