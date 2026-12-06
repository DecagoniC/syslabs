# ЛР5. Хранилище и витрина — пояснительная записка

Срез: 2026-12-05. Стенд — Ubuntu в WSL2, проект `~/stand`.

## Суть в одном абзаце

ЛР5 берёт историю событий из очищенного слоя и таблицы Iceberg и строит из неё аналитическое хранилище ClickHouse. Сначала данные попадают в слой приёма `stg`, оттуда в ядро `core`, из ядра — в витрину `mart` по схеме «звезда»: факт событий, измерение датчика с историей места установки и измерение времени. По витрине строится дашборд Superset. Один и тот же вопрос решается тремя путями — файлы озера, таблица Iceberg через Trino и витрина ClickHouse — и сравниваются время и прочитанный объём.

```text
clean Parquet + Iceberg
        │
        ▼
   stg.events → core.events / core.sensor_daily → mart.fact_events
                                                   + mart.dim_sensor
                                                   + mart.dim_time
                                                          │
                                                          ▼
                                               mart.events_hourly → Superset
```

## Кто что делает

| Участник | Роль в ЛР5 |
|---|---|
| ClickHouse | аналитическая база: хранит слои `stg`, `core`, `mart` и считает запросы |
| `stg` | приём: события из Parquet озера через функцию `s3` |
| `core` | ядро: типизированные события и суточные атрибуты датчика |
| `mart` | витрина: звезда, SCD2-измерение и материализованный агрегат |
| Superset | дашборд по витрине: графики и вопросы к данным |
| DuckDB / Trino / ClickHouse | три пути к одному ответу: файлы, lakehouse, витрина |

Главная мысль: озеро удобно для хранения истории, но не для быстрых дашбордов. ClickHouse хранит данные колонками и заранее считает агрегаты, а звезда делает запросы дашборда простыми и предсказуемыми.

## 1. Цель и исходные данные

Построить в ClickHouse слои приёма, ядра и витрин, звезду с историей изменения измерения, дашборд Superset и сравнить три пути к одному вопросу.

Исходные данные:

- очищенный слой ЛР3 `s3://lake/clean/events/` — 25 суток 2026-10-21…11-14, 12 903 558 строк;
- таблица ЛР4 `lake.clean.events`;
- движок Trino, ClickHouse, Superset.

## Что используется

- **ClickHouse** — колоночная аналитическая СУБД. Быстро считает агрегаты по большим таблицам; данные лежат в частях `MergeTree`, запросы идут по HTTP или родному протоколу.
- **MergeTree** — основной движок таблиц ClickHouse: строки отсортированы по `ORDER BY`, партиции отсекаются по ключу партиционирования.
- **SummingMergeTree** — движок, который при слиянии частей суммирует числовые колонки; используется для готового агрегата `mart.events_hourly`.
- **Материализованное представление** — не сохранённый запрос, а правило: при вставке в таблицу фактов ClickHouse сам считает агрегат и пишет его в отдельную таблицу. Поэтому историю нужно загружать после создания представления или отдельно дополнять.
- **Звезда** — схема витрины: таблица фактов с измерениями и несколько таблиц-измерений. Факт хранит события/меры, измерения — описательные атрибуты.
- **Зернистость факта** — что означает одна строка факта; здесь — одно событие.
- **SCD2** — slowly changing dimension type 2: у строки измерения есть `valid_from`, `valid_to`, `is_current`, поэтому видна история изменения атрибута.
- **Superset** — веб-инструмент визуализации. Подключается к ClickHouse через ClickHouse Connect, строит датасеты, графики и дашборд.
- **ClickHouse Connect** — Python/HTTP-драйвер ClickHouse; строка подключения Superset — `clickhousedb://student:student@warehouse:8123/mart`.
- **Функция `s3`** — табличная функция ClickHouse, которая читает Parquet прямо из объектного хранилища по URL.
- **DuckDB, Trino, Parquet, S3** — три пути к одному ответу: файлы озера, таблица lakehouse и витрина ClickHouse. Они читают разные представления одних данных.
- **`Processed` / `read_rows` / `read_bytes`** — счётчики ClickHouse: сколько строк и байт реально прочитал запрос.

## 2. Профиль и сервисы

В `.env`:

```text
BI=superset
COMPOSE_FILE=compose.yaml:compose.s3-garage.yaml:compose.engine-trino.yaml:compose.bi-superset.yaml
```

Запуск:

```bash
docker compose --profile lab5 up -d
```

Поднялись `warehouse` (ClickHouse 26.3.32.14) и `bi` (Superset 6.1.0); `engine`, `catalog`, `collector`, `s3` продолжают работать. ClickHouse отвечает на `localhost:8123`, Superset — на `localhost:8088` (student/student).

## 3. Слои хранилища

- `stg` — приём: сырые события суток из Parquet очищенного слоя в S3;
- `core` — ядро: типизированные события и суточные атрибуты датчика;
- `mart` — витрины: звезда, измерения, материализованное представление.

Таблицы:

```text
stg.events          MergeTree, PARTITION BY toYYYYMMDD(event_time)
core.events         MergeTree, PARTITION BY toYYYYMMDD(event_time)
core.sensor_daily   MergeTree, PARTITION BY toYYYYMM(day)
mart.fact_events    MergeTree, PARTITION BY toYYYYMM(event_time)
mart.dim_sensor     ReplacingMergeTree, SCD2 по месту установки
mart.dim_time       ReplacingMergeTree, часы
mart.events_hourly  SummingMergeTree, агрегат для дашборда
```

## 4. Загрузка приёма

`jobs/stg_load.sql` читает сутки из S3 функцией `s3`:

```sql
DELETE FROM stg.events WHERE toDate(event_time) = {day:Date};
INSERT INTO stg.events SELECT ... FROM s3(
  'http://s3:9000/lake/clean/events/event_date=<day>/*.parquet',
  'studentaccess','studentsecretkey','Parquet');
```

Повторная загрузка суток сначала удаляет строки этих суток, затем вставляет заново; копий нет. Загружены все 25 суток: **12 903 558 строк** в `stg.events`.

## 5. Витрина «звезда»

Зернистость факта `mart.fact_events` — **одно событие**. Колонки: `event_key`, `event_time`, `sensor_id`, `country`, `measurement_id`.

Измерения:

- `mart.dim_sensor` — SCD2 по месту установки: `sensor_id`, `sensor_type`, `country`, `latitude`, `longitude`, `location_id`, `valid_from`, `valid_to`, `is_current`;
- `mart.dim_time` — час: `hour`, `date`, `hour_of_day`.

Партиционирование и сортировка факта: `PARTITION BY toYYYYMM(event_time)`, `ORDER BY (event_time, sensor_id, event_key)`. Дашборд спрашивает диапазоны времени и страны; месячные партиции дают pruning по месяцу, сортировка по времени — диапазонные чтения. Дневные партиции на 25 суток дали бы больше частей без выигрыша.

Агрегат для дашборда:

```sql
CREATE TABLE mart.events_hourly (...) ENGINE = SummingMergeTree ORDER BY (hour, country);
CREATE MATERIALIZED VIEW mart.events_hourly_mv TO mart.events_hourly AS
SELECT toStartOfHour(event_time) AS hour, ifNull(country, '') AS country, count() AS events
FROM mart.fact_events GROUP BY hour, country;
```

В `mart.events_hourly` 999 строк; сумма `events` равна 12 903 558.

## 6. История измерения

Координаты в сырье — строки с разным форматированием (`15.140` и `15.14` — одно место). Поэтому ключ истории — `location_id`; если он пуст, используются координаты.

`core.sensor_daily` — 49 606 строк «датчик × сутки» с последними координатами суток. `mart.dim_sensor` — 2 200 версий, из них 2 194 текущих (у части датчиков было перемещение).

Пример: датчик 83801.

| valid_from | valid_to | location_id | latitude | longitude | is_current |
|---|---|---|---|---|---|
| 2026-10-21 | 2026-11-07 | 73818 | 51.646 | 15.140 | 0 |
| 2026-11-08 | NULL | 94965 | 53.928 | 14.446 | 1 |

Запрос «как выглядели данные на дату»:

```sql
SELECT ... FROM mart.dim_sensor
WHERE sensor_id = 83801
  AND valid_from <= DATE '2026-10-21'
  AND (valid_to IS NULL OR valid_to >= DATE '2026-10-21');
```

на 2026-10-21 даёт `51.646 / 15.140 / 73818`, на 2026-11-14 — `53.928 / 14.446 / 94965`.

## 7. Дашборд Superset

URL: `http://localhost:8088`, dashboard `sensors-dashboard`, вход student/student.

| График | Вопрос | Тип | Почему |
|---|---|---|---|
| События по часам и странам | Как меняется число событий по часам и странам? | line (`echarts_timeseries_line`) | время по X, несколько стран — линии; виден тренд и провалы |
| События по странам | Какая страна даёт больше всего событий? | bar (`echarts_timeseries_bar`) | сравнение трёх категорий по длине столбца |
| Датчики по странам | Как распределены датчики по странам? | pie (`pie`) | часть целого для трёх категорий |

Источник графиков — `mart.events_hourly` и `mart.dim_sensor`; все три графика отдают данные через API Superset.

## 8. Три пути к одному ответу

Вопрос: «Сколько событий по странам за всю историю?»

| Путь | Запрос | Медиана трёх запусков | Прочитано |
|---|---|---:|---|
| Файлы озера, DuckDB | `read_parquet('s3://lake/clean/events/**/*.parquet')` | 0,103 с | 25 файлов, 615,2 КиБ, 70 GET |
| Lakehouse, Trino | `lake.clean.events` | 1,932 с | 25 splits, 12 903 558 строк, 13,54 МБ physical |
| Витрина, ClickHouse | `mart.events_hourly` | 0,002 с | 999 строк, 9 029 байт |

Ответы совпадают:

```text
AT  2 846 145
CZ  1 335 887
PL  8 721 526
```

Разница объясняется тем, что читает каждый путь: DuckDB читает только колонку `country` из 25 Parquet-файлов (615 КиБ); Trino читает 25 splits и 13,54 МБ physical; ClickHouse читает заранее посчитанный агрегат из 999 строк (9 КиБ). Витрина самая быстрая, потому что агрегат уже материализован.

## 9. Каталог и связи сервисов

В `CATALOG.md` добавлены строки `stg.events`, `core.events`, `core.sensor_daily`, `mart.fact_events`, `mart.dim_sensor`, `mart.dim_time`, `mart.events_hourly` и связи:

- Superset → ClickHouse: `clickhousedb://student:student@warehouse:8123/mart`;
- `jobs/stg_load.sql` → S3: `http://s3:9000/lake/clean/events/…`, ключ `studentaccess`;
- `jobs/mart_load.sql` → ClickHouse: локальный `warehouse:8123`, `student`.

## 10. Повторяемость

Повторная загрузка 2026-10-23 через `stg_load.sql` и `mart_load.sql` не изменила числа:

```text
stg   12 903 558
core  12 903 558
fact  12 903 558
hourly 12 903 558
```

## 11. Выводы

- Хранилище разделено на `stg`, `core`, `mart`; у каждого слоя своё назначение.
- Витрина построена по звезде: факт на событие, измерения датчика (SCD2 по месту) и времени; сортировка и партиции обоснованы запросами дашборда.
- История места установки ведётся, запрос «как выглядели данные на дату» выполняется.
- Витрина наполняется из Parquet озера; повтор суток не создаёт копий.
- Дашборд Superset содержит три графика с названными вопросами и обоснованными типами.
- Один вопрос решён тремя путями; ответы совпадают, время и прочитанный объём приведены.

Дополнительное задание с набором, повторённым десять раз, не выполнялось.
