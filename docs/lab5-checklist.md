# ЛР5. Чеклист защиты

Все команды — в WSL, из `~/stand`.

Краткая памятка на одну страницу: [lab5-memo.md](lab5-memo.md).

Профиль ЛР5: если `warehouse`/`bi`/`engine` не запущены, поднять `docker compose --profile lab5 up -d`.

## Перед защитой

```bash
docker compose ps -a
curl -s http://localhost:8123/ping
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8088/health
```

Ожидаемо: `warehouse`, `bi`, `engine`, `catalog`, `collector`, `s3` — Up; ClickHouse `Ok.`; Superset `200`. В `.env`: `BI=superset`, в `COMPOSE_FILE` есть `compose.bi-superset.yaml`.

## 1. Слои stg / core / mart

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SHOW DATABASES" < /dev/null
```

Ожидаемо: `stg`, `core`, `mart`.

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT (SELECT count() FROM stg.events) AS stg,
                  (SELECT count() FROM core.events) AS core,
                  (SELECT count() FROM mart.fact_events) AS fact,
                  (SELECT sum(events) FROM mart.events_hourly) AS hourly" < /dev/null
```

Ожидаемо: `12 903 558` во всех четырёх колонках.

## 2. Загрузка из озера и повтор

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --param_day=2026-10-23 < jobs/stg_load.sql
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --param_day=2026-10-23 < jobs/mart_load.sql
```

Повторить ещё раз и снова посчитать строки — числа те же, копий нет:

```text
stg   12 903 558
core  12 903 558
fact  12 903 558
hourly 12 903 558
```

Сказать:

> «`stg_load.sql` читает сутки очищенного слоя из S3 функцией `s3`, удаляет строки этих суток и вставляет заново. `mart_load.sql` повторяет stg → core → mart за те же сутки. Повтор не добавляет копий».

## 3. Звезда и материализованное представление

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "DESCRIBE mart.fact_events" < /dev/null
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT engine, partition_key, sorting_key FROM system.tables
           WHERE database='mart' AND name IN ('fact_events','dim_sensor','events_hourly')" < /dev/null
```

Ожидаемо:

- факт: `event_key`, `event_time`, `sensor_id`, `country`, `measurement_id`; `PARTITION BY toYYYYMM(event_time)`, `ORDER BY (event_time, sensor_id, event_key)`;
- `dim_sensor` — ReplacingMergeTree, SCD2;
- `events_hourly` — SummingMergeTree, `ORDER BY (hour, country)`.

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() FROM mart.events_hourly" < /dev/null
```

Ожидаемо: `999`.

Сказать:

> «Зернистость факта — одно событие. Измерения: датчик с историей места установки и время с часом. Факт партиционирован по месяцу и отсортирован по времени, датчику и ключу; дашборд спрашивает диапазоны времени и страны, поэтому месячный pruning и сортировка по времени подходят. Агрегат для дашборда считает материализованное представление `events_hourly`».

## 4. История измерения

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() AS versions, countIf(is_current=1) AS current
           FROM mart.dim_sensor" < /dev/null
```

Ожидаемо: 2 200 версий, 2 194 текущих.

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT sensor_id, latitude, longitude, location_id, valid_from, valid_to, is_current
           FROM mart.dim_sensor WHERE sensor_id=83801 ORDER BY valid_from" < /dev/null
```

Ожидаемо:

```text
83801  51.646  15.140  73818  2026-10-21  2026-11-07  0
83801  53.928  14.446  94965  2026-11-08  NULL        1
```

Запрос «как выглядели данные на дату»:

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT sensor_id, latitude, longitude, location_id
           FROM mart.dim_sensor WHERE sensor_id=83801
             AND valid_from <= DATE '2026-10-21'
             AND (valid_to IS NULL OR valid_to >= DATE '2026-10-21')" < /dev/null
```

на 2026-10-21 даёт `51.646 / 15.140 / 73818`, на 2026-11-14 — `53.928 / 14.446 / 94965`.

## 5. Дашборд Superset

Открыть `http://localhost:8088`, вход student/student, dashboard `sensors-dashboard`.

Проверить через API:

```bash
TOKEN=$(curl -s -X POST http://localhost:8088/api/v1/security/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"student","password":"student","provider":"db","refresh":false}' |
  python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8088/api/v1/chart/ |
  python3 -c 'import sys,json; print([(x["id"],x["slice_name"],x["viz_type"]) for x in json.load(sys.stdin)["result"]])'
```

Ожидаемо: три графика:

- `События по часам и странам` — `echarts_timeseries_line`;
- `События по странам` — `echarts_timeseries_bar`;
- `Датчики по странам` — `pie`.

Сказать:

> «На дашборде три вопроса. Динамика событий по часам и странам — линии, потому что время по X и несколько стран. Сравнение стран по числу событий — столбцы. Распределение датчиков по странам — круговая, часть целого для трёх категорий».

## 6. Три пути к одному ответу

Вопрос: «Сколько событий по странам за всю историю?»

Файлы озера, DuckDB:

```bash
cat > /tmp/lake_q.sql <<'SQL'
.timer on
SELECT country, count(*) AS events
FROM read_parquet('s3://lake/clean/events/**/*.parquet', hive_partitioning = true)
GROUP BY country ORDER BY country;
SQL
docker compose run --rm -T duckdb -init init.sql < /tmp/lake_q.sql
```

Ожидаемо: `AT 2 846 145`, `CZ 1 335 887`, `PL 8 721 526`; медиана около `0,103 с`; 25 файлов, 615 КиБ, 70 GET.

Lakehouse, Trino:

```bash
docker compose exec -T engine trino --catalog lake --schema clean --progress \
  --execute "SELECT country, count(*) AS events FROM events GROUP BY country ORDER BY country" < /dev/null
```

Ожидаемо те же три числа; 25 splits, 12 903 558 строк, physical input 13,54 МБ; медиана около `1,93 с`.

Витрина, ClickHouse:

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --time --query "SELECT country, sum(events) AS events FROM mart.events_hourly
                  GROUP BY country ORDER BY country" < /dev/null
```

Ожидаемо те же числа; `0,002 с`; 999 строк, 9 029 байт.

Сказать:

> «Ответы совпадают. DuckDB читает 25 Parquet-файлов, только колонку `country` — 615 КиБ. Trino читает 25 splits и 13,54 МБ physical. ClickHouse читает готовый агрегат из 999 строк — 9 КиБ. Поэтому витрина самая быстрая: агрегат уже материализован».

## 7. Каталог и связи

```bash
grep -A 6 '^## stg.events' CATALOG.md
grep -A 6 '^## mart.fact_events' CATALOG.md
grep -A 8 '^### Superset → ClickHouse' CATALOG.md
```

Ожидаемо: строки слоёв и связи Superset/`stg_load.sql`/`mart_load.sql` с ClickHouse и S3.

## 8. Дополнительное задание

Не выполнялось: нужен отдельный набор из повторённых десяти раз суток в отдельном префиксе, таблице lakehouse и таблицах витрины, замер трёх путей и удаление набора. Основное задание ЛР5 закрыто.

## Короткая речь

> «В ЛР5 я разделил ClickHouse на слои `stg`, `core`, `mart`. `stg_load.sql` читает сутки очищенного слоя из S3 и заменяет их в `stg.events`; повтор не создаёт копий. Витрина — звезда: факт на событие, измерение датчика с историей места установки по `location_id` и измерение времени; факт партиционирован по месяцу и отсортирован по времени. История измерения проверена запросом на дату: датчик 83801 до 7 ноября был в точке 73818, с 8 ноября — в 94965. В Superset три графика с обоснованными типами. Один вопрос решён тремя путями: ответы совпали, времена 0,103 / 1,93 / 0,002 с, прочитано 615 КиБ / 13,54 МБ / 9 КиБ».
