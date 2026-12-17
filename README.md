# IoT Sensor Streaming Pipeline

Independent personal portfolio project with synthetic device telemetry. The runnable local simulator demonstrates event-time processing without needing a broker; optional Kafka producer/consumer examples are separated under `examples/`.

## Architecture

```mermaid
flowchart LR
    A[Synthetic sensor simulator] --> B[Out-of-order event stream]
    B --> C[Watermark + allowed lateness]
    C --> D[Tumbling window aggregates]
    C --> E[Device sessions]
    C --> F[Device health]
    C --> G[Temperature anomaly flags]
    C --> H[Late-event side output]
    I[Optional Kafka examples] -. integration shape .-> B
```

## Demonstrates

- Event time versus arrival order
- Watermarks and late-event handling
- Five-minute tumbling windows by device
- Sessionization with an inactivity gap
- Device-health and battery status
- Statistical temperature anomaly detection

## Run

```bash
python3 src/stream_processor.py --simulate
python3 -m unittest discover -s tests -v
```

Output: `output/stream_summary.json`.

The Kafka files are example integration code only and require a broker plus a Kafka client library.

Modern portfolio layer: GitHub Actions CI, Dockerfile, and optional Kafka producer/consumer examples separated from the runnable simulator.
