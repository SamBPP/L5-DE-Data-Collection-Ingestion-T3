# L5-DE-Data-Collection-Ingestion-T3

A practical mini-project for Level 5 Data Engineering learners to practise producing, transforming, and persisting streaming data with a lightweight Kafka stack.

## Learning outcomes
- Explain producers, brokers, topics, and consumer groups.
- Run a local stack (Docker Compose) and explore with Kafka UI.
- Produce & consume JSON events in Python.
- Apply a transformation pipeline before writing.
- Persist to JSONL, CSV, SQLite; handle bad events gracefully.
- Use logging/counters and basic retries/backoff.

## Layout
```
.
├── producer.py        # emits events
├── consumer.py        # reads -> transforms -> writes to sink
├── transforms.py      # pure functions
├── sinks.py           # Console, JSONL, CSV, SQLite
├── schemas.py         # event generators
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Quick start
- `docker compose up -d`
- `python -m venv .venv`
- For Windows: `.venv\Scripts\activate`
- For macOS/Linux: `source .venv/bin/activate`
- `pip install -r requirements.txt`

# Produce
```bash
python producer.py --topic events --schema clicks --max 50 --rate 10
python producer.py --topic events --schema orders --max 0 --rate 5
```

# Consume (choose a sink)
``` bash
python consumer.py --topic events --sink console
python consumer.py --topic events --sink jsonl --sink_path ./out/events.jsonl
python consumer.py --topic events --sink csv --sink_path ./out/events.csv
python consumer.py --topic events --sink sqlite --sink_path ./out/events.db
```

## Configuration
- `--bootstrap localhost:9092, --topic events`
- Consumer: `--auto_offset_reset earliest|latest`
- Producer: `--acks 0|1|all, small linger_ms`

## Transforms & validation
- parse_ts (UTC normalisation), add_ingest_ts, filter_negative_amounts, scrub_user_agent
- Bad events raise ValueError -> skipped with warning

## Logging & troubleshooting
- Producer retries if broker not ready
- Consumer logs processed & bad counts
- Kafka UI: http://localhost:8080
