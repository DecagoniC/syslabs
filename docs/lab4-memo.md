# ЛР4. Памятка

Одна страница: что запустить, что показать, какие числа назвать.

Числа ниже — для полного прогона с нуля. На текущем стенде обслуживание уже выполнено: было 1 снимок и 25 файлов; если после этого делали вставку/откат/компакцию, снимков может быть больше.

## Запуск

```bash
docker compose --profile lab4 up -d
```

`catalog` + `catalog-db` — каталог Iceberg, `engine` — Trino, `collector`, `s3`.
В `.env`: `ENGINE=trino`; в `COMPOSE_FILE` есть `compose.engine-trino.yaml`.

Префиксы команд:

```text
Trino: docker compose exec -T engine trino --catalog lake --schema clean --execute "..."
Spark: docker compose run --rm spark /opt/spark/bin/spark-sql --conf spark.ui.enabled=false -e "..."
DuckDB: docker compose run --rm -T duckdb -init init.sql -c "..."
```

## Цифры

| Что | Значение |
|---|---:|
| `lake.clean.events` | 12 903 558 строк, 25 суток |
| Файлов после компакции | 25 (до — 48) |
| Trino с предикатом на 2026-10-23 | 1 split, 958 604 строки, 18,28 МБ |
| Trino без предиката | 48 splits до компакции, 25 после |
| Снимков после expire | 1 (до — 50) |
| Объектов таблицы | 226 → 128 |
| Объём объектов | 484 673 025 → 424 411 787 байт |
| Ошибочная вставка | 12 903 558 → 13 862 162 → 12 903 558 |
| `measurement_id` у старых строк | 0 непустых, файлы не переписаны |

Почему 48 до компакции: 24 суток загружены по одной вставке, а 2026-11-07 — 24 вставками по часу; `24 + 24 = 48` снимков и файлов. После компакции 24 файла за 2026-11-07 стали одним: `24 + 1 = 25` файлов.

## 7 проверок

**1. Таблица и строки**

```sql
SHOW TABLES;                 -- events
SELECT count(*) FROM events; -- 12903558
DESCRIBE events;             -- 15 столбцов, последний measurement_id
```

**2. Trino: предикат**

```sql
EXPLAIN ANALYZE SELECT count(country) FROM events
WHERE event_time >= TIMESTAMP '2026-10-23 00:00:00'
  AND event_time <  TIMESTAMP '2026-10-24 00:00:00';
-- Splits: 1
```

Без предиката:

```sql
EXPLAIN ANALYZE SELECT count(country) FROM events;
-- Splits: 25 после компакции (48 до неё)
```

`count(country)`, а не `count(*)`, чтобы Trino реально читал колонку, а не брал число строк из метаданных. Точные строки и байты в отчёте — для запроса ЛР2 с `date_trunc`.

**3. Снимки и файлы — до компакции и expire**

```sql
SELECT count(*) FROM "events$snapshots"; -- 48 после загрузки; 50 после отката
SELECT count(*) FROM "events$files";     -- 48 до компакции
SELECT snapshot_id FROM "events$snapshots" ORDER BY committed_at DESC LIMIT 1;
```

`48` — это результат `count(*)`, а не число строк в списке снимков. Запрос `SELECT snapshot_id, committed_at, operation, summary ...` вернёт по строке на каждый снимок: 48 строк после загрузки, 1 после expire, 2 на текущем стенде.

**4. Откат**

Повторить вставку суток:

```sql
INSERT INTO lake.clean.events
SELECT * FROM lake.clean.events
WHERE event_time >= TIMESTAMP '2026-10-23 00:00:00'
  AND event_time <  TIMESTAMP '2026-10-24 00:00:00';
```

```sql
SELECT count(*) FROM events; -- 13862162
SELECT count(*) FROM lake.clean.events VERSION AS OF <snapshot_id>; -- 12903558
CALL lake.system.rollback_to_snapshot('clean.events', <snapshot_id>);
SELECT count(*) FROM events; -- снова 12903558
```

**5. Компакция**

```sql
CALL lake.system.rewrite_data_files(table => 'clean.events');
SELECT count(*) FROM "events$files"; -- 25
```

Переписана только 2026-11-07: было 24 файла, стал 1. Всего 48 → 25.

**6. Устаревание**

```sql
CALL lake.system.expire_snapshots(table => 'clean.events',
    older_than => TIMESTAMP '2026-12-05 23:59:59', retain_last => 1);
SELECT count(*) FROM "events$snapshots"; -- 1
SELECT count(*) FROM "events$files";     -- 25
```

Снимков 50 → 1; объектов 226 → 128; текущие 25 файлов остались: один снимок ссылается на 25 файлов.

**7. Эволюция схемы**

```sql
SELECT count(*) FROM events WHERE measurement_id IS NOT NULL; -- 0
ALTER TABLE lake.clean.events ADD COLUMN measurement_id BIGINT; -- уже выполнено
```

Список 25 файлов до и после `ALTER TABLE` совпал: файлы данных не переписаны.

## Каталог

```bash
grep -A 8 '^## lake.clean.events' CATALOG.md
grep -A 12 '^## Связи сервисов' CATALOG.md
```

Строка таблицы `lake.clean.events`; связи DuckDB/Trino/Spark с Lakekeeper и S3.

## Речь на 30 секунд

> «Таблица Iceberg `lake.clean.events` создана поверх очищенного слоя: схема v1, скрытая партиция по дню `event_time`. Загружены 25 суток — 12,9 млн строк; последние полные сутки 2026-11-07 загружены 24 часовыми вставками. Trino с предикатом на сутки читает 1 файл и 958 тыс. строк, без предиката — все файлы. Показал ошибочную вставку, чтение прошлого снимка через `VERSION AS OF` и откат `rollback_to_snapshot`. Компакция уменьшила файлы с 48 до 25, переписав только партицию с 24 файлами. `expire_snapshots` оставил один снимок и уменьшил объекты с 226 до 128. Добавление `measurement_id` не переписало файлы: список совпал, у старых строк поле пусто».

## Если спросят

- **Чем таблица отличается от папки?** — каталог хранит имя, схему и расположение; Iceberg — снимки и список файлов; данные — Parquet в S3.
- **Почему партиция скрытая?** — `day(event_time)` записана в partition spec, а не в Parquet; Trino отсекает файлы по метаданным.
- **Почему снимок один, а файлов 25?** — снимок — версия метаданных; он ссылается на 25 файлов. `retain_last => 1` не сливает файлы.
- **Почему `count(country)`?** — `count(*)` может посчитаться по метаданным; `count(country)` заставляет читать файлы.
- **Почему компакция тронула только 2026-11-07?** — по умолчанию `min-input-files = 5`; в остальных партициях по одному файлу.
- **Почему `expire` не удалил текущие данные?** — он удаляет только файлы, на которые не ссылается оставленный снимок.
- **Почему `ALTER TABLE` не переписал файлы?** — схема хранится в метаданных; старые строки читают новое поле как `NULL`.
- **Дополнительное задание?** — конкурентные записи не делались; основное закрыто.
