# ЛР6. Чеклист защиты

Все команды — в WSL, из `~/stand`.

Профиль ЛР6: если стенд на другом профиле — `docker compose --profile lab5 stop`, затем `docker compose --profile lab6 up -d`.

## Перед защитой

```bash
docker compose ps -a
docker compose exec -T broker rpk topic list < /dev/null
docker compose exec -T broker rpk cluster health < /dev/null
```

Ожидаемо: `broker` Up healthy, `collector` Up, `s3`, `catalog` Up; темы `sensors-events` и `sensors-events-replay` по 3 партиции. В `.env`: `BROKER=redpanda`, `COLLECTOR_MODE=produce`, `COLLECTOR_TOPIC=sensors-events`.

## 1. Схема и реестр

```bash
curl -s http://localhost:8081/config/sensors-events-value; echo
curl -s http://localhost:8081/subjects; echo
```

Ожидаемо: `{"compatibilityLevel":"BACKWARD"}`; subject’ы `sensors-events-value` и `sensors-events-replay-value`.

Проверка несовместимой схемы:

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

Ожидаемо: `{"is_compatible": false}`. Регистрация той же схемы даёт 409 `TYPE_MISMATCH`.

Сказать:

> «Схема v2 зарегистрирована под `<тема>-value`. Режим BACKWARD: новый читатель читает старые данные. Несовместимая смена `sensor_id` с long на string проверку не прошла и при регистрации получила 409».

## 2. Ключ и партиции

```bash
docker compose exec -T broker rpk topic describe sensors-events -p < /dev/null
```

Ожидаемо: 3 партиции. Ключ сообщения — `sensor_id`.

Сказать:

> «Ключ `sensor_id` сохраняет порядок событий одного датчика: все его сообщения идут в одну партицию. Три партиции дают до трёх потребителей группы; для трёх стран и одного узла этого достаточно».

## 3. Produce: сборщик публикует и пишет файлы

```bash
docker compose logs --tail=20 collector | grep -E 'start|poll|closed|lake_upload'
docker compose exec -T broker rpk topic describe sensors-events -p < /dev/null
```

Ожидаемо в журнале: `mode=produce`, `closed` и `lake_upload` трёх файлов, `poll` с `new`; в теме ненулевые high-watermark. Запись в файлы продолжается.

Сказать:

> «В режиме produce каждое новое событие публикуется в тему с ключом `sensor_id` через Avro-сериализатор реестра. Файлы и копия в озеро продолжают работать. Если брокер недоступен, ошибка идёт в журнал, запись не останавливается».

## 4. Replay часа

```bash
docker compose run --rm -e COLLECTOR_REPLAY_SPEED=3600 collector replay < /dev/null
docker compose exec -T broker rpk topic describe sensors-events-replay -p < /dev/null
zcat data/raw/stream/dt=2026-11-07/hour=12/*.jsonl.gz | wc -l
```

Ожидаемо: `events=45360`; high-watermark по партициям 15 207 / 15 668 / 14 485, сумма **45 360**; в файлах часа тоже **45 360** строк.

Сказать:

> «Replay читает записанный час из слоя сырья и публикует его в отдельную тему с ускорением. Число сообщений совпало с числом событий в файлах часа».

## 5. Sink и raw.topic

```bash
pgrep -af 'jobs/sink.py' || nohup .venv/bin/python jobs/sink.py > /tmp/sink.log 2>&1 &
docker compose exec -T broker rpk group describe sink < /dev/null
```

Ожидаемо: группа `sink` Stable, `TOTAL-LAG=0`; в журнале `written s3://lake/raw/topic/...` и `committed`.

```bash
docker compose run --rm -T duckdb -init init.sql -c \
"SELECT count(*) AS rows, count(DISTINCT event_key) AS keys
 FROM read_parquet('s3://lake/raw/topic/**/*.parquet', hive_partitioning=true);
 SELECT count(*) AS files FROM glob('s3://lake/raw/topic/**/*.parquet');" < /dev/null
```

Ожидаемо: `90 720` строк, `45 360` различных ключей, 20 файлов (после двух повторов).

Сказать:

> «Sink читает тему группой `sink`, разбирает Avro по схеме из реестра и пишет Parquet в `raw.topic` с разбиением по `received_at` на `dt` и `hour`. Смещение фиксируется после записи файла. Повторный replay добавил копии в сырой слой: строк 90 720, но различных ключей 45 360».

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

Ожидаемо:

```text
topic_keys 45360, stream_keys 45360, only_topic 0, only_stream 0
```

Сказать:

> «За общий час ключи совпадают: 45 360 в теме и 45 360 в потоке, расхождений нет».

## 7. Отставание группы

Остановить потребитель:

```bash
pkill -f 'jobs/sink.py'
```

Отправить ещё один replay:

```bash
docker compose run --rm -e COLLECTOR_REPLAY_SPEED=3600 collector replay < /dev/null
docker compose exec -T broker rpk group describe sink < /dev/null
```

Ожидаемо: `TOTAL-LAG=45360`, по партициям 15 207 / 15 668 / 14 485.

Запустить снова:

```bash
nohup .venv/bin/python jobs/sink.py > /tmp/sink2.log 2>&1 &
docker compose exec -T broker rpk group describe sink < /dev/null
```

Ожидаемо: `TOTAL-LAG=0`, `CURRENT-OFFSET` равен `LOG-END-OFFSET` по всем партициям.

Сказать:

> «Пока потребитель остановлен, лаг растёт: 45 360 сообщений. После запуска группа догоняет тему, и лаг уходит в ноль».

## 8. Каталог и связи

```bash
grep -A 6 '^## sensors-events' CATALOG.md
grep -A 6 '^## raw.topic' CATALOG.md
grep -A 8 '^### sink →' CATALOG.md
```

Ожидаемо: темы, набор `raw.topic` и связи сборщика/sink с брокером, реестром и S3.

## 9. Дополнительное задание

Распределение сообщений по партициям: `sensors-events` 2 177 / 2 213 / 2 011; `sensors-events-replay` 30 414 / 31 336 / 28 970. Перекос небольшой (максимум к минимуму около 1,1); ключ `sensor_id` распределяет датчики ровно. Отдельный опыт с намеренным перекосом не выполнялся.

## Короткая речь

> «В ЛР6 сборщик в режиме produce публикует каждое событие в Redpanda по Avro-схеме из реестра, ключ — `sensor_id`; запись в файлы и озеро продолжается. Схема v2 зарегистрирована, режим BACKWARD, несовместимая смена типа отклонена с 409. Replay часа дал 45 360 сообщений — ровно столько же событий в файлах часа. Sink группой `sink` читает тему, пишет Parquet в `raw.topic` и фиксирует смещения после записи. Ключи `raw.topic` и `raw.stream` за час совпали: 45 360 и ноль расхождений. Лаг при остановке вырос до 45 360 и ушёл в ноль после запуска».
