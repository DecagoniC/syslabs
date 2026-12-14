# ЛР7. Чеклист по приёмке

Перед проверкой:

```bash
docker compose --profile lab8 stop
docker compose --profile lab7 up -d
docker compose ps -a
```

## 1. Spark считает, lakehouse и витрина совпадают

**Что проверяем:** агрегаты пишутся в `lake.clean.events_hourly`, витрина `mart.events_hourly` загружена из неё, итоги суток совпадают.

```bash
docker compose exec -T orchestrator airflow dags test lab7_daily 2026-11-11 < /dev/null
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SELECT day, count(*) AS rows, sum(events) AS events FROM events_hourly WHERE day = DATE '2026-11-10' GROUP BY day" < /dev/null
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() AS rows, sum(events) AS events FROM mart.events_hourly WHERE toDate(hour) = DATE '2026-11-10'"
```

Ожидаемо в обеих таблицах: **32 строки / 362 426 событий**; весь `mart.events_hourly` — 999 строк / 12 903 558 событий.

## 2. План Spark объяснён

**Что проверяем:** число стадий, ключи перемешивания, объём чтения и отсечение партиций по суткам.

```bash
docker compose run --rm --service-ports spark \
  /opt/spark/bin/spark-submit /opt/jobs/aggregate.py 2026-11-10 2>&1 | tee /tmp/lab7-plan.log
grep -E 'Exchange|hashpartitioning|Scan|day=|rows=' /tmp/lab7-plan.log
```

Ожидаемо: 10 физических узлов и два `Exchange`:

- `hashpartitioning(day, hour, country, sensor_id, 200)` — частичный `count(DISTINCT sensor_id)`;
- `hashpartitioning(day, hour, country, 200)` — финальная агрегация.

Для 2026-11-10 читается 362 426 строк; фильтр по `event_time` отсекает партиции по дню.

## 3. Есть запуск по расписанию и повторный счёт

**Что проверяем:** DAG включён, в журнале есть scheduled-запуск, backfill за прошедшие сутки работает.

```bash
docker compose exec -T orchestrator airflow dags unpause lab7_daily
docker compose exec -T orchestrator airflow dags list-runs lab7_daily
```

```bash
docker compose exec -T orchestrator airflow backfill create \
  --dag-id lab7_daily --from-date 2026-11-04 --to-date 2026-11-07 \
  --max-active-runs 1 < /dev/null
```

Ожидаемо: есть `scheduled__2026-12-13T01:30:00+00:00`; три backfill-запуска за 2026-11-03…05 завершаются успешно. Scheduled-запуск упал на проверке свежести из-за неполных суток 2026-12-12 — это одновременно демонстрация проверки качества.

## 4. Повторный запуск не создаёт дублей

**Что проверяем:** повторный счёт тех же суток заменяет партиции, а не добавляет строки.

```bash
docker compose exec -T orchestrator airflow dags test lab7_daily 2026-11-11 < /dev/null
docker compose exec -T orchestrator airflow dags test lab7_daily 2026-11-11 < /dev/null
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() AS rows, sum(events) AS events FROM mart.events_hourly WHERE toDate(hour) = DATE '2026-11-10'"
```

Ожидаемо после двух запусков: те же **32 строки / 362 426 событий**; в lakehouse и витрине дублей нет.

## 5. Проверки качества и каталог

**Что проверяем:** есть проверки свежести, обязательных полей и диапазона; нарушение видно в журнале; каталог дополнен.

```bash
docker compose exec -T orchestrator airflow tasks states lab7_daily scheduled__2026-12-13T01:30:00+00:00
```

```bash
grep -A 8 '^## lake.clean.events_hourly' CATALOG.md
grep -A 8 '^## mart.events_hourly' CATALOG.md
grep -A 8 '^### orchestrator' CATALOG.md
```

Ожидаемо: задача `check` в scheduled-запуске в состоянии `failed`; в каталоге есть `lake.clean.events_hourly`, обновлённая `mart.events_hourly` и связи оркестратора.

## Дополнительное задание

Не выполнялось: перекос ключей в соединении, соль/широковещание и замеры до/после.
