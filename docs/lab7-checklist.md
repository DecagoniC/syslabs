# ЛР7. Чеклист защиты

Чеклист по пунктам приёмки: [lab7-acceptance.md](lab7-acceptance.md).

## Запуск

**Что делает:** поднимает Airflow, Spark, Trino, ClickHouse, S3 и каталог.
**Зачем:** конвейеру нужны batch-движок, витрина и оркестратор.

```bash
docker compose --profile lab7 up -d
```

## Перед защитой

**Что делает:** проверяет контейнеры, DAG и журнал запусков.
**Зачем:** убедиться, что Airflow видит DAG, а не только файл на диске.

```bash
docker compose ps -a
docker compose exec -T orchestrator airflow dags list
docker compose exec -T orchestrator airflow dags list-runs lab7_daily
```

## 1. Пакетное задание Spark

**Что делает:** запускает Spark-агрегат за 2026-11-10 и читает lakehouse.
**Зачем:** показать расчёт `events`, `sensors`, `sum_p1` и запись партиции дня.

```bash
docker compose run --rm --service-ports spark \
  /opt/spark/bin/spark-submit /opt/jobs/aggregate.py 2026-11-10
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SELECT day, count(*) AS rows, sum(events) AS events FROM events_hourly GROUP BY day ORDER BY day" < /dev/null
```

## 2. Витрина

**Что делает:** считает строки и суммы в `mart.events_hourly`.
**Зачем:** проверить, что витрина загружена из lakehouse без дублей.

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() AS rows, sum(events) AS events FROM mart.events_hourly"
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT toDate(hour) AS day, count() AS rows, sum(events) AS events
           FROM mart.events_hourly
           WHERE toDate(hour) BETWEEN DATE '2026-11-03' AND DATE '2026-11-05'
           GROUP BY day ORDER BY day"
```

## 3. Конвейер вручную

**Что делает:** выполняет DAG целиком за 2026-11-10.
**Зачем:** проверить цепочку `clean → load → aggregate → mart → check`.

```bash
docker compose exec -T orchestrator airflow dags test lab7_daily 2026-11-11 < /dev/null
```

## 4. Повторный счёт

**Что делает:** запускает backfill за три дня.
**Зачем:** показать повторный счёт без изменения чисел.

```bash
docker compose exec -T orchestrator airflow backfill create \
  --dag-id lab7_daily --from-date 2026-11-04 --to-date 2026-11-06 \
  --max-active-runs 1 < /dev/null

docker compose exec -T orchestrator airflow backfill create \
  --dag-id lab7_daily --from-date 2026-11-06 --to-date 2026-11-07 \
  --max-active-runs 1 < /dev/null
```

```bash
docker compose exec -T orchestrator airflow dags list-runs lab7_daily
```

## 5. Расписание

**Что делает:** включает DAG и смотрит журнал.
**Зачем:** нужен запуск по расписанию 01:30, а не только ручной.

```bash
docker compose exec -T orchestrator airflow dags unpause lab7_daily
docker compose exec -T orchestrator airflow dags list
docker compose exec -T orchestrator airflow dags list-runs lab7_daily
```

## 6. Проверки качества

**Что делает:** смотрит состояния задач scheduled-запуска.
**Зачем:** показать, что проверка качества останавливает конвейер на неполных данных.

```bash
docker compose exec -T orchestrator airflow tasks states lab7_daily scheduled__2026-12-13T01:30:00+00:00
```

## 7. Каталог

**Что делает:** ищет строки lakehouse/витрины и связи оркестратора.
**Зачем:** каталог должен описывать новые наборы данных.

```bash
grep -A 8 '^## lake.clean.events_hourly' CATALOG.md
grep -A 8 '^## mart.events_hourly' CATALOG.md
grep -A 8 '^### orchestrator' CATALOG.md
```
