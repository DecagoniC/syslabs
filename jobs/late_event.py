import argparse
import glob
import gzip
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext


def as_millis(value):
    if isinstance(value, (int, float)):
        return int(value)
    moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return int(moment.timestamp() * 1000)


def read_event(path):
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                return json.loads(line)
    raise SystemExit(f"no events in {path}")


def latest_file(pattern):
    files = sorted(glob.glob(pattern, recursive=True))
    if not files:
        raise SystemExit(f"no files match {pattern}")
    return files[-1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="sensors-events")
    parser.add_argument("--file", default="")
    parser.add_argument("--hours-back", type=int, default=2)
    args = parser.parse_args()

    path = args.file or latest_file("data/raw/stream/**/*.jsonl.gz")
    event = read_event(path)
    now = datetime.now(timezone.utc)
    late = now - timedelta(hours=args.hours_back)
    sensor_id = event["sensor_id"]
    event["event_time"] = as_millis(late.isoformat())
    event["received_at"] = as_millis(now.isoformat())
    event["event_key"] = f"{sensor_id}|{late.strftime('%Y-%m-%dT%H:%M:%S.000Z')}"

    registry = SchemaRegistryClient(
        {"url": os.environ.get("REGISTRY_URL", "http://localhost:8081")}
    )
    latest = registry.get_latest_version(f"{args.topic}-value")
    serializer = AvroSerializer(registry, latest.schema.schema_str)
    context = SerializationContext(args.topic, MessageField.VALUE)
    producer = Producer(
        {
            "bootstrap.servers": os.environ.get("BROKER_BOOTSTRAP", "localhost:9092"),
            "enable.idempotence": True,
            "acks": "all",
        }
    )
    producer.produce(
        args.topic,
        key=str(sensor_id).encode("utf-8"),
        value=serializer(event, context),
    )
    producer.flush(10)
    print(f"sent late event topic={args.topic} file={path} event_time={late.isoformat()}")


if __name__ == "__main__":
    main()
