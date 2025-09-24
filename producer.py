import json
import time
import argparse
import logging
from typing import Optional
from kafka import KafkaProducer, errors as kerrors
from schemas import SCHEMAS

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s - %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
log = logging.getLogger("producer")

def make_producer(bootstrap: str, acks: str = "all", retries: int = 0) -> KafkaProducer:
    # Configure sane defaults
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks=acks,
        linger_ms=20,
        retries=retries,
        max_in_flight_requests_per_connection=5,
        request_timeout_ms=15000,
    )

def deliver(topic: str, producer: KafkaProducer, value: dict, key: Optional[str] = None) -> None:
    future = producer.send(topic, key=(key.encode() if key else None), value=value)
    try:
        meta = future.get(timeout=10)
        log.debug("Delivered to %s [%d] @ %d", meta.topic, meta.partition, meta.offset)
    except Exception as e:
        log.exception("Delivery failed: %s", e)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="events")
    ap.add_argument("--schema", choices=SCHEMAS.keys(), default="clicks")
    ap.add_argument("--max", type=int, default=10, help="How many events to emit (0 = infinite)")
    ap.add_argument("--rate", type=float, default=5.0, help="Events per second")
    ap.add_argument("--acks", default="all", help="Kafka acks setting (0, 1, all)")
    args = ap.parse_args()

    # Backoff connect
    backoff = 1.0
    for attempt in range(6):
        try:
            producer = make_producer(args.bootstrap, acks=args.acks)
            # force metadata fetch
            producer.partitions_for(args.topic)
            break
        except kerrors.NoBrokersAvailable:
            log.warning("Broker unavailable at %s. Retrying in %.1fs...", args.bootstrap, backoff)
            time.sleep(backoff)
            backoff *= 2
    else:
        log.error("Could not connect to Kafka at %s", args.bootstrap)
        return

    schema = SCHEMAS[args.schema]
    interval = 1.0 / max(args.rate, 0.001)
    i = 0
    try:
        while True:
            i += 1
            event = schema.generator(i)
            deliver(args.topic, producer, event, key=event.get("event_id"))
            if args.max and i >= args.max:
                break
            time.sleep(interval)
    except KeyboardInterrupt:
        log.info("Interrupted by user.")
    finally:
        log.info("Flushing and closing producer...")
        producer.flush(10)
        producer.close(10)

if __name__ == "__main__":
    main()
