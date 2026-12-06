# ЛР5. Памятка

Одна страница: что запустить, что показать, какие числа назвать.

## Запуск

```bash
docker compose --profile lab5 up -d
```

`warehouse` — ClickHouse `:8123`, `bi` — Superset `:8088`, `engine` — Trino, `catalog`, `collector`, `s3`.
Вход в Superset: `student / student`.

Префикс команд ClickHouse:

```text
docker compose exec -T warehouse clickhouse-client -u student --password student
```

## Цифры

| Что | Значение |
|---|---:|
| `stg.events` / `core.events` / `mart.fact_events` | 12 903 558 строк |
| `mart.events_hourly` | 999 строк, сумма `events` = 12 903 558 |
| `mart.dim_sensor` | 2 200 версий, 2 194 текущих |
| `mart.dim_time` | 334 строки |
| Датчик 83801 | 2 версии места |
| Ответ по странам | AT 2 846 145, CZ 1 335 887, PL 8 721 526 |

## 7 проверок

**1. Слои**

```sql
SHOW DATABASES;  -- stg, core, mart
```

**2. Строки во всех слоях**

```sql
SELECT (SELECT count() FROM stg.events) AS stg,
       (SELECT count() FROM core.events) AS core,
       (SELECT count() FROM mart.fact_events) AS fact,
       (SELECT sum(events) FROM mart.events_hourly) AS hourly;
-- 12903558 во всех четырёх
```

**3. Звезда**

```sql
DESCRIBE mart.fact_events;
SELECT engine, partition_key, sorting_key FROM system.tables
WHERE database='mart' AND name IN ('fact_events','dim_sensor','events_hourly');
```

- `fact_events` — `MergeTree`, `PARTITION BY toYYYYMM(event_time)`, `ORDER BY (event_time, sensor_id, event_key)`;
- `dim_sensor` — `ReplacingMergeTree`, SCD2;
- `events_hourly` — `SummingMergeTree`, `ORDER BY (hour, country)`.

**4. История измерения**

```sql
SELECT count() AS versions, countIf(is_current=1) AS current FROM mart.dim_sensor;
-- 2200 / 2194

SELECT sensor_id, latitude, longitude, location_id, valid_from, valid_to, is_current
FROM mart.dim_sensor WHERE sensor_id=83801 ORDER BY valid_from;
-- 51.646 / 15.140 / 73818, 2026-10-21..2026-11-07, 0
-- 53.928 / 14.446 / 94965, 2026-11-08..NULL, 1
```

На дату:

```sql
SELECT sensor_id, latitude, longitude, location_id
FROM mart.dim_sensor
WHERE sensor_id=83801
  AND valid_from <= DATE '2026-10-21'
  AND (valid_to IS NULL OR valid_to >= DATE '2026-10-21');
-- 51.646 / 15.140 / 73818
```

**5. Дашборд**

`http://localhost:8088` → `sensors-dashboard` → три графика:

- «События по часам и странам» — линия;
- «События по странам» — столбцы;
- «Датчики по странам» — круговая.

**6. Три пути к одному ответу**

| Путь | Время | Прочитано |
|---|---:|---:|
| DuckDB, Parquet | 0,103 с | 615 КиБ, 25 файлов |
| Trino, Iceberg | 1,932 с | 13,54 МБ physical, 25 splits |
| ClickHouse, витрина | 0,002 с | 9 029 байт, 999 строк |

Запрос везде один:

```sql
SELECT country, count(*) AS events
FROM ...
GROUP BY country ORDER BY country;
```

**7. Каталог**

```bash
grep -A 6 '^## stg.events' CATALOG.md
grep -A 6 '^## mart.fact_events' CATALOG.md
grep -A 8 '^### Superset → ClickHouse' CATALOG.md
```

## Речь на 30 секунд

> «В ClickHouse три слоя: `stg` — приём, `core` — ядро, `mart` — витрина. `stg_load.sql` читает сутки Parquet из S3, удаляет эти сутки и вставляет заново; повтор не даёт копий. Витрина — звезда: факт на одно событие, измерение датчика с историей места и измерение времени. История проверена на датчике 83801: до 7 ноября одна точка, с 8 ноября другая. В Superset три графика: линия, столбцы и круговая. Один вопрос решён тремя путями: ответы совпали, времена 0,103 / 1,93 / 0,002 с, прочитано 615 КиБ / 13,54 МБ / 9 КиБ. Витрина быстрее всех, потому что читает готовый агрегат из 999 строк».

## Если спросят

- **Почему звезда?** — дашборд спрашивает время, страну и датчик; факт на событие, измерения отдельно; запросы простые.
- **Почему SCD2?** — датчик меняет место; нужна история: `valid_from`, `valid_to`, `is_current`.
- **Почему `SummingMergeTree`?** — `events_hourly` хранит готовые суммы по часу и стране; дашборд не считает 12,9 млн строк.
- **Почему ClickHouse быстрее?** — колонки, сортировка, партиция по месяцу и готовый агрегат: 9 КБ против 13,5 МБ.
- **Почему повтор не дублирует?** — `DELETE` суток + `INSERT` из S3; повторная загрузка тех же суток заменяет их.
- **Почему партиция по месяцу?** — дашборд ходит по диапазонам времени; месяц отсекает лишние данные.
- **Дополнительное задание?** — набор ×10 не делался; основное закрыто.
