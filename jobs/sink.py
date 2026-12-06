import json
import os
import signal
import time
from collections import defaultdict
from datetime import datetime, timezone

import duckdb
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

TOPIC = os.environ.get("SINK_TOPIC", "sensors-events-replay")
GROUP = os.environ.get("SINK_GROUP", "sink")
BOOTSTRAP = os.environ.get("SINK_BOOTSTRAP", "localhost:9092")
REGISTRY = os.environ.get("SINK_REGISTRY", "http://localhost:8081")
S3_ENDPOINT = os.environ.get("SINK_S3_ENDPOINT", "localhost:9000")
BUCKET = os.environ.get("SINK_BUCKET", "lake")

stop = False
buffers = defaultdict(list)
last_offsets = {}
consumer = None
con = None


def log(*parts, **fields):
    extra = " ".join(f"{key}={value}" for key, value in fields.items())
    print(datetime.now(timezone.utc).isoformat(timespec="seconds"), *parts, extra, flush=True)


def handle_signal(_signum, _frame):
    global stop
    stop = True


def as_datetime(value):
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc)


def as_naive(value):
    return as_datetime(value).astimezone(timezone.utc).replace(tzinfo=None)


def hour_of(value):
    moment = as_datetime(value).astimezone(timezone.utc)
    return moment.strftime("%Y-%m-%d"), moment.strftime("%H")


def write_parquet(day, hour, records):
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE batch (
            event_key VARCHAR,
            event_time TIMESTAMP,
            received_at TIMESTAMP,
            source VARCHAR,
            measurement_id BIGINT,
            sensor_id BIGINT,
            sensor_type VARCHAR,
            country VARCHAR,
            indoor INTEGER,
            values_json VARCHAR
        )
        """
    )
    con.executemany(
        "INSERT INTO batch VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        records,
    )
    name = f"part-{time.time_ns()}.parquet"
    path = f"s3://{BUCKET}/raw/topic/dt={day}/hour={hour}/{name}"
    con.execute(
        f"COPY (SELECT * FROM batch) TO '{path}' "
        "(FORMAT PARQUET, COMPRESSION zstd)"
    )
    log("written", path, "rows", len(records))


def flush():
    for (day, hour), records in list(buffers.items()):
        write_parquet(day, hour, records)
        del buffers[(day, hour)]
    if last_offsets:
        offsets = [
            TopicPartition(TOPIC, partition, offset)
            for partition, offset in last_offsets.items()
        ]
        consumer.commit(offsets=offsets, asynchronous=False)
        log("committed", {f"p{p}": o for p, o in last_offsets.items()})
        last_offsets.clear()


def main():
    global consumer, con
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        f"""
        CREATE OR REPLACE SECRET s3sec (
            TYPE s3,
            KEY_ID 'studentaccess',
            SECRET 'studentsecretkey',
            ENDPOINT '{S3_ENDPOINT}',
            URL_STYLE 'path',
            USE_SSL false,
            REGION 'stand'
        )
        """
    )

    registry = SchemaRegistryClient({"url": REGISTRY})
    deserializer = AvroDeserializer(registry)
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    consumer.subscribe([TOPIC])
    context = SerializationContext(TOPIC, MessageField.VALUE)
    log("start", topic=TOPIC, group=GROUP)

    last_flush = time.monotonic()
    try:
        while not stop:
            message = consumer.poll(1.0)
            if message is None:
                if buffers and time.monotonic() - last_flush > 5:
                    flush()
                    last_flush = time.monotonic()
                continue
            if message.error():
                log("error", message.error())
                continue
            event = deserializer(message.value(), context)
            if not isinstance(event, dict):
                log("skip", "bad avro")
                continue
            received = event.get("received_at")
            if received is None:
                log("skip", "no received_at")
                continue
            day, hour = hour_of(received)
            row = (
                str(event.get("event_key") or ""),
                as_naive(event["event_time"]),
                as_naive(received),
                str(event.get("source") or ""),
                event.get("measurement_id"),
                event.get("sensor_id"),
                event.get("sensor_type"),
                event.get("country"),
                event.get("indoor"),
                json.dumps(event.get("values") or {}, ensure_ascii=False),
            )
            buffers[(day, hour)].append(row)
            last_offsets[message.partition()] = message.offset() + 1
            if sum(len(items) for items in buffers.values()) >= 5000:
                flush()
                last_flush = time.monotonic()
        flush()
    finally:
        consumer.close()
        con.close()
        log("stop")


if __name__ == "__main__":
    main()
