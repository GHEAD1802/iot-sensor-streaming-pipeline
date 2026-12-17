import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from stream_processor import process_stream, simulate_events  # noqa: E402


class StreamTests(unittest.TestCase):
    def test_simulator_is_deterministic(self):
        self.assertEqual(simulate_events(seed=9, count=10), simulate_events(seed=9, count=10))

    def test_late_event_side_output(self):
        events = [
            {"event_id": "1", "device_id": "sensor-01", "timestamp": "2026-12-17T12:10:00Z", "temperature_c": 21, "humidity_pct": 40, "battery_pct": 90},
            {"event_id": "2", "device_id": "sensor-01", "timestamp": "2026-12-17T12:00:00Z", "temperature_c": 21, "humidity_pct": 40, "battery_pct": 91},
        ]
        result = process_stream(events, allowed_lateness_seconds=60)
        self.assertEqual(result["accepted_events"], 1)
        self.assertEqual(len(result["late_events"]), 1)

    def test_windows_sessions_and_health(self):
        result = process_stream(simulate_events(seed=42, count=60))
        self.assertTrue(result["windows"])
        self.assertTrue(result["sessions"])
        self.assertEqual(len(result["device_health"]), 4)


if __name__ == "__main__":
    unittest.main()
