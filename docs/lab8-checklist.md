# ЛР8. Чеклист защиты

Чеклист по пунктам приёмки: [lab8-acceptance.md](lab8-acceptance.md).

## Запуск

**Что делает:** останавливает lab7 и поднимает broker, registry, Flink, ClickHouse и Superset.
**Зачем:** потоковому заданию нужны брокер и Flink, а batch-движок не нужен.

```bash
docker compose --profile lab7 stop
docker compose --profile lab8 up -d
```

## Перед защитой

**Что делает:** проверяет тему replay и список Flink-заданий.
**Зачем:** убедиться, что тема не пуста, а задание не висит в FAILED.

```bash
docker compose ps -a
docker compose exec -T broker rpk topic describe sensors-events-replay -p < /dev/null
curl -s http://localhost:8083/jobs/overview; echo
```

## 1. Задержка события

**Что делает:** считает p50/p95/p99 задержки `received_at − event_time`.
**Зачем:** по ним выбрать окно и watermark, а не наугад.

```bash
docker compose run --rm -T duckdb -init init.sql < jobs/latency.sql
```

## 2. Потоковое задание

**Что делает:** отправляет `stream.sql` в Flink и проверяет job/checkpoints.
**Зачем:** задание должно читать Kafka, считать окна и писать Iceberg.

```bash
docker compose exec -T stream /opt/flink/bin/sql-client.sh -f /opt/jobs/stream.sql
```

```bash
curl -s http://localhost:8083/jobs/overview; echo
curl -s http://localhost:8083/jobs/<job_id>/checkpoints; echo
```

## 3. Результат потока

**Что делает:** читает `mart.events_rt`.
**Зачем:** проверить строки по часам и странам и общий итог 45 360.

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT hour, country, events, sensors, sum_p1 FROM mart.events_rt ORDER BY hour, country"
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() AS rows, sum(events) AS events FROM mart.events_rt"
```

## 4. Витрина потока

**Что делает:** создаёт представление `mart.events_rt` над lakehouse.
**Зачем:** Superset не читает Iceberg напрямую, ему нужна витрина ClickHouse.

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --multiquery < jobs/mart_rt.sql
```

## 5. Панель Superset

**Что делает:** проверяет Superset и строку каталога.
**Зачем:** панель должна быть доступна и описана.

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8088/health
```

```bash
grep -A 8 '^## mart.events_rt' CATALOG.md
```

## 6. Позднее событие

**Что делает:** отправляет событие старше watermark и снова читает витрину.
**Зачем:** показать, что позднее событие не попадает в закрытое окно.

```bash
.venv/bin/python jobs/late_event.py --topic sensors-events-replay --hours-back 2
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() AS rows, sum(events) AS events FROM mart.events_rt"
```

## 7. Сверка с батчем

**Что делает:** сравнивает `mart.events_hourly` и `mart.events_rt` по часам и странам.
**Зачем:** объяснить разницу потокового и пакетного счёта.

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT hour, country, events FROM mart.events_hourly
           WHERE hour IN (toDateTime('2026-11-07 11:00:00'), toDateTime('2026-11-07 12:00:00'))
           ORDER BY hour, country"
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT hour, country, events FROM mart.events_rt ORDER BY hour, country"
```

## 8. Каталог

**Что делает:** ищет `lake.clean.events_rt`, `mart.events_rt` и связи stream.
**Зачем:** каталог должен описывать realtime-наборы.

```bash
grep -A 8 '^## lake.clean.events_rt' CATALOG.md
grep -A 8 '^## mart.events_rt' CATALOG.md
grep -A 8 '^### stream' CATALOG.md
```
