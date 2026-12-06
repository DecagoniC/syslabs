#!/usr/bin/env python3

import argparse
import os
from datetime import date, datetime, timedelta, timezone

import boto3
from botocore.config import Config

LAYER_SETTINGS = {
    "raw": {
        "prefix": "raw/",
        "date_marker": "/dt=",
        "default_days": 56,
    },
    "clean": {
        "prefix": "clean/",
        "date_marker": "/event_date=",
        "default_days": 90,
    },
}


def read_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Не задана переменная {name}")
    return value


def create_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=read_env("S3_ENDPOINT"),
        region_name=read_env("S3_REGION"),
        aws_access_key_id=read_env("S3_ACCESS_KEY"),
        aws_secret_access_key=read_env("S3_SECRET_KEY"),
        config=Config(
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def get_partition_date(key: str, date_marker: str) -> date | None:
    if date_marker not in key:
        return None

    date_text = key.split(date_marker, 1)[1][:10]

    try:
        return date.fromisoformat(date_text)
    except ValueError:
        return None


def find_old_objects(s3, bucket: str, prefix: str, date_marker: str, cutoff: date):
    old_objects = []
    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            partition = get_partition_date(key, date_marker)

            if partition is not None and partition < cutoff:
                old_objects.append(
                    {
                        "key": key,
                        "size": obj["Size"],
                        "partition": partition,
                    }
                )

    old_objects.sort(key=lambda item: item["key"])
    return old_objects


def delete_old_objects(s3, bucket: str, old_objects) -> int:
    deleted = 0

    for start in range(0, len(old_objects), 1000):
        batch = old_objects[start:start + 1000]
        objects_to_delete = [{"Key": item["key"]} for item in batch]

        response = s3.delete_objects(
            Bucket=bucket,
            Delete={"Objects": objects_to_delete},
        )

        errors = response.get("Errors", [])
        for error in errors:
            print(f"Ошибка удаления {error['Key']}: {error['Message']}")

        deleted += len(batch) - len(errors)

    return deleted


def main() -> None:
    parser = argparse.ArgumentParser(description="Удаление старых партиций озера")
    parser.add_argument("--layer", choices=LAYER_SETTINGS, required=True)
    parser.add_argument("--days", type=int)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    settings = LAYER_SETTINGS[args.layer]
    days = args.days if args.days is not None else settings["default_days"]

    if days <= 0:
        parser.error("--days должен быть больше нуля")

    bucket = read_env("S3_BUCKET")
    cutoff = datetime.now(timezone.utc).date() - timedelta(days=days)
    s3 = create_s3_client()

    old_objects = find_old_objects(
        s3=s3,
        bucket=bucket,
        prefix=settings["prefix"],
        date_marker=settings["date_marker"],
        cutoff=cutoff,
    )

    print(f"Слой: {args.layer}")
    print(f"Срок хранения: {days} суток")
    print(f"Отсечка: {cutoff}")
    print(f"Режим: {'dry-run' if args.dry_run else 'delete'}")

    for item in old_objects:
        action = "Будет удалён" if args.dry_run else "Удаляю"
        print(
            f"{action}: {item['key']} "
            f"({item['size']} байт, партиция {item['partition']})"
        )

    if args.dry_run:
        deleted = 0
    else:
        deleted = delete_old_objects(s3, bucket, old_objects)

    total_bytes = sum(item["size"] for item in old_objects)

    print(f"Найдено объектов: {len(old_objects)}")
    print(f"Общий размер: {total_bytes} байт")
    print(f"deleted={deleted}")


if __name__ == "__main__":
    main()
