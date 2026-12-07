# ЛР4. Чеклист защиты

## Запуск

```bash
docker compose --profile lab4 up -d
```

## Перед защитой

```bash
docker compose ps -a
cat conf/trino/lake.properties
cat conf/spark/spark-defaults.conf
cat data/duckdb/init.sql
```

## 1. Таблица создана и наполнена

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SHOW TABLES" < /dev/null
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SELECT count(*) FROM events" < /dev/null
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "DESCRIBE events" < /dev/null
```

## 2. Trino: предикат сокращает splits и объём

```bash
docker compose exec -T engine trino --catalog lake --schema clean --execute \
"EXPLAIN ANALYZE SELECT count(country) FROM events
 WHERE event_time >= TIMESTAMP '2026-10-23 00:00:00'
   AND event_time <  TIMESTAMP '2026-10-24 00:00:00'" < /dev/null | grep -E 'Splits|Input:'
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean --execute \
"EXPLAIN ANALYZE SELECT count(country) FROM events" < /dev/null | grep -E 'Splits|Input:'
```

## 3. Снимки и откат

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT count(*) FROM "events$snapshots"' < /dev/null
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT count(*) FROM "events$files"' < /dev/null
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT snapshot_id FROM "events$snapshots" ORDER BY committed_at DESC LIMIT 1' < /dev/null
```

```bash
docker compose run --rm spark /opt/spark/bin/spark-sql --conf spark.ui.enabled=false \
  -e "INSERT INTO lake.clean.events SELECT * FROM lake.clean.events WHERE event_time >= TIMESTAMP '2026-10-23 00:00:00' AND event_time < TIMESTAMP '2026-10-24 00:00:00';" < /dev/null
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SELECT count(*) FROM events" < /dev/null
```

```bash
docker compose run --rm spark /opt/spark/bin/spark-sql --conf spark.ui.enabled=false \
  -e "SELECT count(*) FROM lake.clean.events VERSION AS OF <snapshot_id>;" < /dev/null
```

```bash
docker compose run --rm spark /opt/spark/bin/spark-sql --conf spark.ui.enabled=false \
  -e "CALL lake.system.rollback_to_snapshot('clean.events', <snapshot_id>);" < /dev/null
```

## 4. Компакция

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT count(*) FROM "events$files"' < /dev/null
```

## 5. Устаревание снимков

```bash
docker compose run --rm spark /opt/spark/bin/spark-sql --conf spark.ui.enabled=false \
  -e "CALL lake.system.expire_snapshots(table => 'clean.events', older_than => TIMESTAMP '2026-12-05 23:59:59', retain_last => 1);" < /dev/null
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT count(*) FROM "events$snapshots"' < /dev/null
```

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT count(*) FROM "events$files"' < /dev/null
```

## 6. Эволюция схемы

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SELECT count(*) FROM events WHERE measurement_id IS NOT NULL" < /dev/null
```

```sql
ALTER TABLE lake.clean.events ADD COLUMN measurement_id BIGINT;
```

## 7. Каталог и связи сервисов

```bash
grep -A 8 '^## lake.clean.events' CATALOG.md
grep -A 12 '^## Связи сервисов' CATALOG.md
```
