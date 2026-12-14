# ЛР6. Чеклист по приёмке

Пункты совпадают с приёмкой основного задания. Перед проверкой:

```bash
docker compose --profile lab8 stop
docker compose --profile lab6 up -d
docker compose ps -a
```

В `.env` должно быть `COLLECTOR_MODE=produce`.

## 1. Сборщик публикует, файлы пишутся, sink пишет raw.topic

**Что проверяем:** событие проходит путь collector → Redpanda → sink → Parquet в озере, при этом запись файлов не останавливается.

```bash
docker compose logs --tail=30 collector | grep -E 'poll|closed|lake_upload'
docker compose exec -T broker rpk topic describe sensors-events -p < /dev/null
pgrep -af 'jobs/sink.py' || nohup .venv/bin/python jobs/sink.py > /tmp/sink.log 2>&1 &
docker compose exec -T broker rpk group describe sink < /dev/null
```

```bash
docker compose run --rm -T duckdb -init init.sql -c \
"SELECT count(*) AS rows, count(DISTINCT event_key) AS keys
 FROM read_parquet('s3://lake/raw/topic/**/*.parquet', hive_partitioning=true);" < /dev/null
```

Ожидаемо: в журнале есть `poll` с `new`, `closed` и `lake_upload`; в теме ненулевые high-watermark; группа `sink` Stable с `TOTAL-LAG=0`; в `raw.topic` не меньше 45 360 различных ключей.

## 2. Схема в реестре, BACKWARD, несовместимое изменение отклонено

**Что проверяем:** схема v2 зарегистрирована; режим BACKWARD; несовместимая схема не проходит проверку и получает 409 при регистрации.

```bash
curl -s http://localhost:8081/config/sensors-events-value; echo
curl -s http://localhost:8081/subjects; echo
```

```bash
curl -s -X POST http://localhost:8081/compatibility/subjects/sensors-events-value/versions/latest \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data @schemas/event-incompatible.json; echo
```

```bash
curl -s -o /tmp/reg.out -w '%{http_code}\n' -X POST \
  http://localhost:8081/subjects/sensors-events-value/versions \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data @schemas/event-incompatible.json
cat /tmp/reg.out
```

Ожидаемо: `{"compatibilityLevel":"BACKWARD"}`; subject’ы `sensors-events-value` и `sensors-events-replay-value`; `{"is_compatible":false}`; код **409** и `TYPE_MISMATCH` в ответе.

## 3. Ключи raw.topic и raw.stream совпадают

**Что проверяем:** sink не потерял и не выдумал события за общий час.

```bash
docker compose run --rm -T duckdb -init init.sql -c \
"WITH topic AS (SELECT DISTINCT event_key FROM read_parquet('s3://lake/raw/topic/dt=2026-11-07/hour=12/*.parquet', hive_partitioning=true)),
 stream AS (SELECT DISTINCT event_key FROM read_json_auto('s3://lake/raw/stream/dt=2026-11-07/hour=12/*.jsonl.gz', columns={event_key:'VARCHAR'}, hive_partitioning=false))
 SELECT (SELECT count(*) FROM topic) AS topic_keys,
        (SELECT count(*) FROM stream) AS stream_keys,
        (SELECT count(*) FROM topic WHERE event_key NOT IN (SELECT event_key FROM stream)) AS only_topic,
        (SELECT count(*) FROM stream WHERE event_key NOT IN (SELECT event_key FROM topic)) AS only_stream;" < /dev/null
```

Ожидаемо: `topic_keys = stream_keys = 45360`, `only_topic = 0`, `only_stream = 0`.

## 4. Replay часа в отдельную тему

**Что проверяем:** час из сырья повторяется в отдельную тему, число сообщений совпадает с числом событий в файлах.

```bash
docker compose exec -T broker rpk topic delete sensors-events-replay
docker compose exec -T broker rpk topic create sensors-events-replay -p 3
docker compose run --rm -e COLLECTOR_REPLAY_SPEED=3600 collector replay < /dev/null
docker compose exec -T broker rpk topic describe sensors-events-replay -p < /dev/null
zcat data/raw/stream/dt=2026-11-07/hour=12/*.jsonl.gz | wc -l
```

Ожидаемо: `events=45360`; сумма high-watermark по трём партициям — **45 360**; в файлах часа — **45 360** строк.

## 5. Лаг sink растёт и уходит в ноль

**Что проверяем:** сообщения не теряются при остановке потребителя, а группа догоняет тему после запуска.

```bash
pkill -f 'jobs/sink.py'
docker compose run --rm -e COLLECTOR_REPLAY_SPEED=3600 collector replay < /dev/null
docker compose exec -T broker rpk group describe sink < /dev/null
```

Ожидаемо при остановленном sink: `TOTAL-LAG=45360` (15 207 + 15 668 + 14 485).

```bash
nohup .venv/bin/python jobs/sink.py > /tmp/sink2.log 2>&1 &
docker compose exec -T broker rpk group describe sink < /dev/null
```

Ожидаемо после запуска: `TOTAL-LAG=0`, `CURRENT-OFFSET` равен `LOG-END-OFFSET` по всем партициям.

## 6. Партиции и ключ обоснованы, каталог дополнен

**Что проверяем:** у темы три партиции, ключ `sensor_id` сохраняет порядок событий датчика; каталог содержит тему, `raw.topic` и связи.

```bash
docker compose exec -T broker rpk topic describe sensors-events -p < /dev/null
grep -A 6 '^## sensors-events' CATALOG.md
grep -A 6 '^## raw.topic' CATALOG.md
grep -A 8 '^### sink →' CATALOG.md
```

Ожидаемо: 3 партиции; в каталоге есть тема `sensors-events`, набор `raw.topic` и связи sink с брокером, реестром и S3.

## Дополнительное задание

Не выполнялось: нужен отдельный опыт с перекосом по ключу, объяснением последствий для порядка и параллельности и проверкой исправления на теме повтора.
