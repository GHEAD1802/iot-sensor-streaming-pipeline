# Local IoT sensor stream processor.
# Synthetic device telemetry only. This module is the runnable simulator;
# Kafka example code lives separately under examples/ and is not required.

from __future__ import annotations

import argparse
import json
import random
import statistics
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def simulate_events(seed: int = 42, count: int = 60) -> list[dict]:
    """Generate deterministic synthetic sensor events, including late data."""
    rng = random.Random(seed)
    start = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
    events = []
    for index in range(count):
        device = f"sensor-{rng.randint(1, 4):02d}"
        timestamp = start + timedelta(seconds=index * 20 + rng.randint(-15, 15))
        temperature = round(rng.gauss(21, 1.2), 2)
        if index in {23, 47}:
            temperature = round(temperature + 14, 2)  # planted anomaly
        events.append(
            {
                "event_id": f"evt-{index:04d}",
                "device_id": device,
                "timestamp": timestamp.isoformat().replace("+00:00", "Z"),
                "temperature_c": temperature,
                "humidity_pct": round(rng.uniform(35, 65), 1),
                "battery_pct": max(5, 100 - index // 2 - rng.randint(0, 3)),
            }
        )
    # Arrival order differs locally from event time to exercise watermark
    # handling without making most of the stream unrealistically late.
    shuffled = []
    for index in range(0, len(events), 6):
        chunk = events[index : index + 6]
        rng.shuffle(chunk)
        shuffled.extend(chunk)
    return shuffled


def load_events(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def process_stream(
    events: list[dict],
    window_minutes: int = 5,
    allowed_lateness_seconds: int = 120,
    session_gap_minutes: int = 10,
) -> dict:
    """Apply watermarking, tumbling windows, sessions, health, and anomalies."""
    accepted, late = [], []
    watermarks: dict[str, datetime] = {}

    for event in events:
        event_time = parse_time(event["timestamp"])
        watermark = watermarks.get(event["device_id"])
        if watermark is not None and event_time < watermark - timedelta(seconds=allowed_lateness_seconds):
            late.append(event)
            continue
        accepted.append(event)
        watermarks[event["device_id"]] = (
            event_time if watermark is None else max(watermark, event_time)
        )

    windows: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for event in accepted:
        event_time = parse_time(event["timestamp"])
        window_start = event_time.replace(
            minute=(event_time.minute // window_minutes) * window_minutes,
            second=0,
            microsecond=0,
        )
        windows[(event["device_id"], window_start.isoformat())].append(event)

    window_rows = []
    for (device_id, window_start), rows in sorted(windows.items()):
        temperatures = [float(row["temperature_c"]) for row in rows]
        window_rows.append(
            {
                "device_id": device_id,
                "window_start": window_start,
                "event_count": len(rows),
                "avg_temperature_c": round(statistics.mean(temperatures), 2),
                "max_temperature_c": max(temperatures),
                "min_battery_pct": min(row["battery_pct"] for row in rows),
            }
        )

    sessions = []
    by_device: dict[str, list[dict]] = defaultdict(list)
    for event in accepted:
        by_device[event["device_id"]].append(event)
    for device_id, rows in sorted(by_device.items()):
        ordered = sorted(rows, key=lambda row: parse_time(row["timestamp"]))
        session = [ordered[0]]
        for event in ordered[1:]:
            gap = parse_time(event["timestamp"]) - parse_time(session[-1]["timestamp"])
            if gap > timedelta(minutes=session_gap_minutes):
                sessions.append(_session_row(device_id, session))
                session = [event]
            else:
                session.append(event)
        sessions.append(_session_row(device_id, session))

    all_temperatures = [float(event["temperature_c"]) for event in accepted]
    mean = statistics.mean(all_temperatures)
    stdev = statistics.pstdev(all_temperatures) or 1.0
    anomalies = []
    for event in accepted:
        z_score = (float(event["temperature_c"]) - mean) / stdev
        if abs(z_score) >= 2.5:
            anomalies.append({**event, "temperature_z_score": round(z_score, 2)})

    device_health = []
    for device_id, rows in sorted(by_device.items()):
        latest = max(rows, key=lambda row: parse_time(row["timestamp"]))
        device_health.append(
            {
                "device_id": device_id,
                "accepted_events": len(rows),
                "last_seen": latest["timestamp"],
                "latest_battery_pct": latest["battery_pct"],
                "health_status": "low_battery" if latest["battery_pct"] < 25 else "ok",
            }
        )

    return {
        "input_events": len(events),
        "accepted_events": len(accepted),
        "late_events": late,
        "windows": window_rows,
        "sessions": sessions,
        "device_health": device_health,
        "anomalies": anomalies,
    }


def _session_row(device_id: str, rows: list[dict]) -> dict:
    return {
        "device_id": device_id,
        "session_start": rows[0]["timestamp"],
        "session_end": rows[-1]["timestamp"],
        "event_count": len(rows),
    }


def run(root: Path) -> dict:
    events = load_events(root / "data/sensor_events.jsonl")
    result = process_stream(events)
    output = root / "output/stream_summary.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--simulate", action="store_true", help="Regenerate synthetic input data")
    args = parser.parse_args()
    if args.simulate:
        path = args.root / "data/sensor_events.jsonl"
        path.write_text(
            "\n".join(json.dumps(event) for event in simulate_events()) + "\n",
            encoding="utf-8",
        )
    result = run(args.root)
    print(
        json.dumps(
            {
                "input_events": result["input_events"],
                "accepted_events": result["accepted_events"],
                "late_events": len(result["late_events"]),
                "windows": len(result["windows"]),
                "sessions": len(result["sessions"]),
                "anomalies": len(result["anomalies"]),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
