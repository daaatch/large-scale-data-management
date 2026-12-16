import argparse
import csv
import json
import math
import time
from confluent_kafka import Producer

CONNECT_SCHEMA = {
    "type": "struct",
    "optional": False,
    "name": "firms.detection",
    "fields": [
        {"field": "latitude", "type": "double", "optional": False},
        {"field": "longitude", "type": "double", "optional": False},
        {"field": "bright_ti4", "type": "double", "optional": True},
        {"field": "scan", "type": "double", "optional": True},
        {"field": "track", "type": "double", "optional": True},
        {"field": "acq_date", "type": "string", "optional": False},
        {"field": "acq_time", "type": "string", "optional": False},
        {"field": "satellite", "type": "string", "optional": True},
        {"field": "instrument", "type": "string", "optional": True},
        {"field": "confidence", "type": "string", "optional": True},
        {"field": "version", "type": "string", "optional": True},
        {"field": "bright_ti5", "type": "double", "optional": True},
        {"field": "frp", "type": "double", "optional": True},
        {"field": "daynight", "type": "string", "optional": True},
    ],
}

# Pre-serialize the static schema prefix once to avoid repeating it 10M times
SCHEMA_PREFIX = (
    '{"schema":' + json.dumps(CONNECT_SCHEMA, separators=(",", ":")) + ',"payload":'
)


def parse_float(val: str):
    return float(val) if val else None


def main():
    parser = argparse.ArgumentParser(description="Replay NASA FIRMS CSV into Kafka")
    parser.add_argument("--file", default="data/firms_1m.csv", help="Path to FIRMS CSV")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="firms-detections", help="Target Kafka topic")
    parser.add_argument("--rate", type=float, default=0, help="Target records/s (0 = max speed)")
    parser.add_argument("--limit", type=int, default=0, help="Max rows to send (0 = all)")
    parser.add_argument("--acks", default="1", help="Kafka acks (use 'all' for RF=3 C3 runs)")
    parser.add_argument("--worker-id", type=int, default=0, help="Slice index for parallel producers")
    parser.add_argument("--num-workers", type=int, default=1, help="Total parallel producers")
    args = parser.parse_args()

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": args.acks,
        "linger.ms": 20,
        "batch.size": 65536,
        "compression.type": "lz4",
        "queue.buffering.max.messages": 200000,
    })

    sent = 0
    errors = 0

    def delivery_cb(err, _msg):
        nonlocal errors
        if err is not None:
            errors += 1

    start = time.perf_counter()

    with open(args.file, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for idx, row in enumerate(reader):
            if idx % args.num_workers != args.worker_id:
                continue

            lat = float(row["latitude"])
            lon = float(row["longitude"])
            # 1x1 degree spatial cell key for balanced topic partitioning
            key = f"{math.floor(lat)}_{math.floor(lon)}".encode("utf-8")

            payload = {
                "latitude": lat,
                "longitude": lon,
                "bright_ti4": parse_float(row.get("bright_ti4", "")),
                "scan": parse_float(row.get("scan", "")),
                "track": parse_float(row.get("track", "")),
                "acq_date": row["acq_date"],
                "acq_time": row["acq_time"],
                "satellite": row.get("satellite", ""),
                "instrument": row.get("instrument", ""),
                "confidence": row.get("confidence", ""),
                "version": row.get("version", ""),
                "bright_ti5": parse_float(row.get("bright_ti5", "")),
                "frp": parse_float(row.get("frp", "")),
                "daynight": row.get("daynight", ""),
            }
            value = (SCHEMA_PREFIX + json.dumps(payload, separators=(",", ":")) + "}").encode("utf-8")

            while True:
                try:
                    producer.produce(args.topic, key=key, value=value, on_delivery=delivery_cb)
                    break
                except BufferError:
                    producer.poll(0.1)

            sent += 1
            if sent % 10000 == 0:
                producer.poll(0)

            if args.rate > 0 and sent % 500 == 0:
                expected = sent / args.rate
                elapsed = time.perf_counter() - start
                if expected > elapsed:
                    time.sleep(expected - elapsed)

            if args.limit > 0 and sent >= args.limit:
                break

    producer.flush()
    elapsed = time.perf_counter() - start
    throughput = sent / elapsed if elapsed > 0 else 0
    print(
        f"[worker {args.worker_id}] Sent {sent:,} records in {elapsed:.2f}s "
        f"({throughput:,.1f} rec/s, errors={errors})"
    )


if __name__ == "__main__":
    main()
