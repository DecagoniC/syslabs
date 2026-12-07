# ЛР5. Чеклист защиты

## Запуск

```bash
docker compose --profile lab5 up -d
```

## Перед защитой

```bash
docker compose ps -a
curl -s http://localhost:8123/ping
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8088/health
```

## 1. Слои stg / core / mart

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SHOW DATABASES" < /dev/null
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT (SELECT count() FROM stg.events) AS stg,
                  (SELECT count() FROM core.events) AS core,
                  (SELECT count() FROM mart.fact_events) AS fact,
                  (SELECT sum(events) FROM mart.events_hourly) AS hourly" < /dev/null
```

## 2. Загрузка из озера и повтор

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --param_day=2026-10-23 < jobs/stg_load.sql
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --param_day=2026-10-23 < jobs/mart_load.sql
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --param_day=2026-10-23 < jobs/stg_load.sql
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --param_day=2026-10-23 < jobs/mart_load.sql
```

## 3. Звезда и материализованное представление

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "DESCRIBE mart.fact_events" < /dev/null
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT engine, partition_key, sorting_key FROM system.tables
           WHERE database='mart' AND name IN ('fact_events','dim_sensor','events_hourly')" < /dev/null
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() FROM mart.events_hourly" < /dev/null
```

## 4. История измерения

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() AS versions, countIf(is_current=1) AS current
           FROM mart.dim_sensor" < /dev/null
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT sensor_id, latitude, longitude, location_id, valid_from, valid_to, is_current
           FROM mart.dim_sensor WHERE sensor_id=83801 ORDER BY valid_from" < /dev/null
```

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT sensor_id, latitude, longitude, location_id
           FROM mart.dim_sensor WHERE sensor_id=83801
             AND valid_from <= DATE '2026-10-21'
             AND (valid_to IS NULL OR valid_to >= DATE '2026-10-21')" < /dev/null
```

## 5. Дашборд Superset

```bash
TOKEN=$(curl -s -X POST http://localhost:8088/api/v1/security/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"student","password":"student","provider":"db","refresh":false}' |
  python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8088/api/v1/chart/ |
  python3 -c 'import sys,json; print([(x["id"],x["slice_name"],x["viz_type"]) for x in json.load(sys.stdin)["result"]])'
```

## 6. Три пути к одному ответу

### DuckDB

```bash
cat > /tmp/lake_q.sql <<'SQL'
.timer on
SELECT country, count(*) AS events
FROM read_parquet('s3://lake/clean/events/**/*.parquet', hive_partitioning = true)
GROUP BY country ORDER BY country;
SQL
docker compose run --rm -T duckdb -init init.sql < /tmp/lake_q.sql
```

### Trino

```bash
docker compose exec -T engine trino --catalog lake --schema clean --progress \
  --execute "SELECT country, count(*) AS events FROM events GROUP BY country ORDER BY country" < /dev/null
```

### ClickHouse

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --time --query "SELECT country, sum(events) AS events FROM mart.events_hourly
                  GROUP BY country ORDER BY country" < /dev/null
```

## 7. Каталог и связи

```bash
grep -A 6 '^## stg.events' CATALOG.md
grep -A 6 '^## mart.fact_events' CATALOG.md
grep -A 8 '^### Superset → ClickHouse' CATALOG.md
```
