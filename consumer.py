import argparse
import json
import logging
from typing import List
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from transforms import PIPELINE
from sinks import ConsoleSink, JsonlSink, CsvSink, SqliteSink

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s - %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
log = logging.getLogger("consumer")

SINKS = {
    "console": ConsoleSink,
    "jsonl": JsonlSink,
    "csv": CsvSink,
    "sqlite": SqliteSink,
}

def apply_pipeline(event: dict) -> dict:
    e = event
    for step in PIPELINE:
        e = step(e)  # may raise ValueError for invalid events
    return e

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--group", default="demo-consumers")
    ap.add_argument("--topic", default="events")
    ap.add_argument("--auto_offset_reset", default="earliest", choices=["earliest", "latest"])
    ap.add_argument("--sink", default="console", choices=SINKS.keys())
    ap.add_argument("--sink_path", default="/mnt/data/events.jsonl", help="Used by file/sqlite sinks")
    args = ap.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        group_id=args.group,
        auto_offset_reset=args.auto_offset_reset,
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        consumer_timeout_ms=0,
        max_poll_interval_ms=300000,
    )

    print("bootstrap_connected:", consumer.bootstrap_connected())
    print("topics:", consumer.topics())  # should include 'events'
    print("partitions(events):", consumer.partitions_for_topic(args.topic))  # e.g. {0}
    consumer.poll(timeout_ms=1000)  # triggers group join/assignment
    print("assignment:", consumer.assignment())  # should show TopicPartition entries

    sink = SINKS[args.sink](args.sink_path) if args.sink != "console" else SINKS[args.sink]()

    bad_count = 0
    processed = 0
    try:
        for msg in consumer:
            try:
                event = msg.value
                event = apply_pipeline(event)
                sink.write(event)
                processed += 1
                if processed % 100 == 0:
                    log.info("Processed %d events", processed)
            except ValueError as ve:
                bad_count += 1
                log.warning("Bad event skipped (%s). Total bad: %d", ve, bad_count)
            except Exception as e:
                log.exception("Unexpected error while processing message: %s", e)
    except KeyboardInterrupt:
        log.info("Shutting down by user request.")
    finally:
        log.info("Processed=%d bad=%d", processed, bad_count)
        consumer.close()

if __name__ == "__main__":
    main()
