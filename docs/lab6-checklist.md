# ЛР6. Чеклист защиты

## Запуск

```bash
docker compose --profile lab5 stop
docker compose --profile lab6 up -d
```

## Перед защитой

```bash
docker compose ps -a
docker compose exec -T broker rpk topic list < /dev/null
docker compose exec -T broker rpk cluster health < /dev/null
```

## 1. Схема и реестр

```bash
curl -s http://localhost:8081/config/sensors-events-value; echo
curl -s http://localhost:8081/subjects; echo
```

```bash
python3 - <<'PY'
import json, urllib.request, urllib.error
schema = json.load(open('schemas/event.avsc'))
for f in schema['fields']:
    if f['name'] == 'sensor_id':
        f['type'] = 'string'
body = json.dumps({'schema': json.dumps(schema)}).encode()
req = urllib.request.Request('http://localhost:8081/compatibility/subjects/sensors-events-value/versions/latest',
    data=body, headers={'Content-Type': 'application/vnd.schemaregistry.v1+json'}, method='POST')
print(urllib.request.urlopen(req).read().decode())
PY
```

## 2. Ключ и партиции

```bash
docker compose exec -T broker rpk topic describe sensors-events -p < /dev/null
```

## 3. Produce: сборщик публикует и пишет файлы

```bash
docker compose logs --tail=20 collector | grep -E 'start|poll|closed|lake_upload'
docker compose exec -T broker rpk topic describe sensors-events -p < /dev/null
```

## 4. Replay часа

```bash
docker compose run --rm -e COLLECTOR_REPLAY_SPEED=3600 collector replay < /dev/null
docker compose exec -T broker rpk topic describe sensors-events-replay -p < /dev/null
zcat data/raw/stream/dt=2026-11-07/hour=12/*.jsonl.gz | wc -l
```

## 5. Sink и raw.topic

```bash
pgrep -af 'jobs/sink.py' || nohup .venv/bin/python jobs/sink.py > /tmp/sink.log 2>&1 &
docker compose exec -T broker rpk group describe sink < /dev/null
```

```bash
docker compose run --rm -T duckdb -init init.sql -c \
"SELECT count(*) AS rows, count(DISTINCT event_key) AS keys
 FROM read_parquet('s3://lake/raw/topic/**/*.parquet', hive_partitioning=true);
 SELECT count(*) AS files FROM glob('s3://lake/raw/topic/**/*.parquet');" < /dev/null
```

## 6. Сверка raw.topic и raw.stream

```bash
docker compose run --rm -T duckdb -init init.sql -c \
"WITH topic AS (SELECT DISTINCT event_key FROM read_parquet('s3://lake/raw/topic/dt=2026-11-07/hour=12/*.parquet', hive_partitioning=true)),
 stream AS (SELECT DISTINCT event_key FROM read_json_auto('s3://lake/raw/stream/dt=2026-11-07/hour=12/*.jsonl.gz', columns={event_key:'VARCHAR'}, hive_partitioning=false))
 SELECT (SELECT count(*) FROM topic) AS topic_keys,
        (SELECT count(*) FROM stream) AS stream_keys,
        (SELECT count(*) FROM topic WHERE event_key NOT IN (SELECT event_key FROM stream)) AS only_topic,
        (SELECT count(*) FROM stream WHERE event_key NOT IN (SELECT event_key FROM topic)) AS only_stream;" < /dev/null
```

## 7. Отставание группы

```bash
pkill -f 'jobs/sink.py'
docker compose run --rm -e COLLECTOR_REPLAY_SPEED=3600 collector replay < /dev/null
docker compose exec -T broker rpk group describe sink < /dev/null
nohup .venv/bin/python jobs/sink.py > /tmp/sink2.log 2>&1 &
docker compose exec -T broker rpk group describe sink < /dev/null
```

## 8. Каталог и связи

```bash
grep -A 6 '^## sensors-events' CATALOG.md
grep -A 6 '^## raw.topic' CATALOG.md
grep -A 8 '^### sink →' CATALOG.md
```
