# Real-Time Streaming Data Pipeline
**Stack:** Apache Kafka · Apache Spark Structured Streaming · Python · Power BI  
**Context:** EPITA Data Engineering, 2025

## What This Does
Processes a continuous stream of e-commerce order events with sub-minute latency.  
Produces rolling aggregated metrics — orders per minute, revenue by category, regional activity — written as CSVs that Power BI refreshes live.

## Architecture
```
Python Producer → Kafka (order_events topic) → Spark Structured Streaming
    → Quality Gate (filter malformed, deduplicate, tag late arrivals)
    → Sliding Window Aggregations (1 min / 30 s)
    → CSV output → Power BI DirectQuery
```

## Project Structure
```
kafka-spark-streaming-pipeline/
├── producer/
│   └── kafka_producer.py        # Simulates order events (normal + faults)
├── consumer/
│   └── spark_streaming.py       # Full Kafka → Spark → CSV pipeline
├── utils/
│   └── data_quality.py          # Malformed filter, dedup, late-arrival tagging
├── simulate_local.py            # Run without Kafka — uses Spark rate source
├── docker-compose.yml           # Kafka + ZooKeeper + Kafka UI
├── requirements.txt
└── output/
    ├── metrics/
    │   ├── order_metrics/       # event_count, revenue, avg_order_value per window
    │   ├── category_metrics/    # revenue, order_count per category per window
    │   └── invalid_events/      # audit log of rejected messages
    └── checkpoints/             # Spark offset state for fault tolerance
```

## Quick Start (No Docker — Local Simulation)
```bash
pip install -r requirements.txt
python simulate_local.py
```
Open `output/metrics/order_metrics/` in Power BI as a Folder data source.

## Full Stack (With Kafka)
```bash
# 1. Start Kafka + ZooKeeper
docker-compose up -d

# 2. Terminal 1 — Spark consumer
python consumer/spark_streaming.py

# 3. Terminal 2 — Kafka producer
python producer/kafka_producer.py

# 4. Kafka UI — http://localhost:8080
```

## Stream Quality Controls
| Control | What It Catches | Where |
|---|---|---|
| Schema validation | Non-JSON, wrong types | `parse_and_validate()` |
| Null / enum check | Missing fields, unknown event types | `filter_malformed()` |
| UUID regex | Garbage order IDs | `filter_malformed()` |
| Amount / quantity guard | Negative or zero values | `filter_malformed()` |
| Deduplication | Retry duplicates from upstream services | `deduplicate()` |
| Late arrival detection | Events > 5 min old | `tag_late_arrivals()` |
| Watermark | Caps state memory, enables window finalization | `.withWatermark()` in Spark |

## Power BI Setup
1. Get Data → Folder → `output/metrics/order_metrics/`
2. Combine files → use `window_start` as the time axis
3. Set scheduled refresh to 1 minute
4. Repeat for `category_metrics/` for category breakdowns
