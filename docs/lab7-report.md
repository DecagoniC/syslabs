# ЛР7. Пакетная обработка и конвейер — пояснительная записка

Срез: 2026-12-13. Стенд — Ubuntu в WSL2, проект `~/stand`.

## 1. Цель

Считать агрегаты по истории пакетным заданием Spark, записывать их в таблицу lakehouse и в витрину ClickHouse и оформить счёт конвейером Airflow с повторным счётом и проверками качества.

## 2. Профиль и компоненты

В `.env`:

```text
ORCHESTRATOR=airflow
COLLECTOR_MODE=record
COMPOSE_FILE=...:compose.orchestrator-airflow.yaml
```

Подняты `catalog`, `catalog-db`, `engine`, `warehouse`, `orchestrator`, `collector`, `s3`; брокер и реестр остановлены.

Airflow 3.3.2 работает на `http://localhost:8082` в одном контейнере `standalone`. В образе есть PySpark 3.5.9, DuckDB 1.5.5, `clickhouse-connect` и клиент ClickHouse; `jobs/` смонтирован в `/opt/jobs`, `dags/` — в `/opt/airflow/dags`.

## 3. Пакетное задание Spark

`jobs/aggregate.py`:

- читает `lake.clean.events` через Iceberg REST-каталог;
- фильтрует сутки аргументом `YYYY-MM-DD`;
- группирует по `day`, часу и стране;
- считает `count(*)`, `count(DISTINCT sensor_id)` и `sum(P1)`;
- создаёт `lake.clean.events_hourly` с партицией по `day`;
- пишет через `overwritePartitions()`, поэтому повторный счёт заменяет только партицию суток;
- печатает `df.explain("formatted")`.

Схема:

```text
day DATE, hour TIMESTAMP, country STRING,
events BIGINT, sensors BIGINT, sum_p1 DOUBLE
```

## 4. План Spark

План содержит 10 физических узлов. Два обмена данными:

1. `hashpartitioning(day, hour, country, sensor_id, 200)` — частичный `count(DISTINCT sensor_id)` и суммы;
2. `hashpartitioning(day, hour, country, 200)` — финальная агрегация.

Сканирование ограничено сутками: фильтр по `event_time` превращается в отсечение партиции `day`; для 2026-11-10 прочитано **362 426** строк, для 2026-11-07 — **1 063 844**. При ручном запуске через сервис `spark` с `--service-ports` интерфейс задания доступен на `http://localhost:4040`; в DAG план печатается в журнал задачи.

## 5. Конвейер Airflow

`dags/lab7_daily.py`:

- расписание `30 1 * * *` (01:30 UTC);
- `start_date=2026-11-01`, `catchup=False`, `max_active_runs=1`;
- обрабатываемые сутки — логическая дата запуска минус один день;
- задачи:

```text
day_of -> clean -> load -> aggregate -> mart -> check
```

- `clean` — DuckDB: `jobs/clean.sql`, S3-секрет, сутки через `SET VARIABLE`;
- `load` — DuckDB: `ATTACH` Iceberg-каталога, `jobs/iceberg_load.sql`;
- `aggregate` — `spark-submit /opt/jobs/aggregate.py`;
- `mart` — `clickhouse-connect`, `jobs/mart_hourly_load.sql`;
- `check` — три проверки качества.

## 6. Загрузка витрины

`jobs/mart_hourly_load.sql`:

- создаёт базу `lake_ice` над REST-каталогом Iceberg;
- удаляет сутки из `mart.events_hourly`;
- вставляет агрегаты из `lake_ice.clean.events_hourly`.

`jobs/lab7_mart_setup.sql` один раз добавляет в `mart.events_hourly` поля `sensors` и `sum_p1` и пересоздаёт MV `events_hourly_mv` с этими колонками (нули), чтобы загрузка ЛР5 не сломалась после расширения схемы.

## 7. Проверки качества

Для каждого дня:

- **свежесть** — последний час не старше 23:00 суток;
- **обязательные поля** — нет пустых `event_key` и `sensor_id = 0`;
- **диапазон** — `indoor` только `0` или `1` (NULL допускается).

При нарушении задача `check` падает, и конвейер останавливается.

## 8. Результаты

Успешный ручной прогон за 2026-11-10:

```text
день          2026-11-10
строк         32
событий       362 426
проверки      required=0 range=0 stale=0
```

Повторный прогон за те же сутки дал те же 32 строки и 362 426 событий; дублей нет.

Три дня повторного счёта (backfill):

| День | Строк | Событий |
|---|---:|---:|
| 2026-11-03 | 72 | 1 068 815 |
| 2026-11-04 | 72 | 1 066 533 |
| 2026-11-05 | 72 | 1 062 025 |

Дополнительно 2026-11-07: 72 строки, 1 063 844 события — эти данные нужны для сверки с потоком ЛР8.

`mart.events_hourly` после успешных прогонов: 999 строк, 12 903 558 событий. Частичные 12-12, попавшие в scheduled-запуск, после разбора удалены из lakehouse и витрины.

## 9. Запуск по расписанию и нарушение проверки

DAG включён. Планировщик создал запуск `scheduled__2026-12-13T01:30:00+00:00`. Он завершился ошибкой проверки свежести: в сырье 2026-12-12 последнее событие — 09:03, сутки неполные. Это показывает, что проверка останавливает конвейер; частичные данные при этом уже успели попасть в lakehouse и витрину до шага `check`.

## 10. Каталог и связи

В `CATALOG.md` добавлены `lake.clean.events_hourly` и обновлена строка `mart.events_hourly`; добавлены связи `orchestrator → Spark`, `orchestrator → DuckDB`, `orchestrator → ClickHouse`, `orchestrator → S3`.

## 11. Выводы

- Spark считает агрегаты по Iceberg и пишет партицию суток в lakehouse.
- Airflow выполняет очистку, загрузку, агрегат, витрину и проверки по расписанию.
- Повторный счёт не создаёт дублей.
- Витрина загружена из lakehouse, итоги суток совпадают.
- Проверка свежести остановила конвейер на неполных сутках.

Дополнительное задание с перекосом соединения не выполнялось.
