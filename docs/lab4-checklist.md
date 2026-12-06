# ЛР4. Чеклист защиты

Все команды — в WSL, из `~/stand`.

Профиль ЛР4: если `engine`/`catalog` не запущены, поднять `docker compose --profile lab4 up -d`.

## Перед защитой

```bash
docker compose ps -a
cat conf/trino/lake.properties
cat conf/spark/spark-defaults.conf
cat data/duckdb/init.sql
```

Ожидаемо: `catalog`, `catalog-db`, `engine`, `collector`, `s3` — Up; `catalog-init` и `catalog-bootstrap` — Exited (0). В `.env`: `ENGINE=trino`, в `COMPOSE_FILE` есть `compose.engine-trino.yaml`.

## 1. Таблица создана и наполнена

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SHOW TABLES" < /dev/null
```

Ожидаемо: `events`.

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SELECT count(*) FROM events" < /dev/null
```

Ожидаемо: `12903558` — столько же строк, сколько в очищенном слое.

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "DESCRIBE events" < /dev/null
```

Ожидаемо: 15 столбцов; последний — `measurement_id bigint` (добавлен на шаге эволюции схемы).

Сказать:

> «Таблица `lake.clean.events` создана в пространстве `clean` по схеме события v1, без `measurement_id`. Партиция скрытая — `day(event_time)`. Загружены 25 суток очищенного слоя: 12 903 558 строк. Последние полные сутки 2026-11-07 загружены 24 вставками по часу, остальные — по суткам. Получилось 48 снимков и 48 файлов данных».

## 2. Trino: предикат сокращает splits и объём

С предикатом на 2026-10-23:

```bash
docker compose exec -T engine trino --catalog lake --schema clean --execute \
"EXPLAIN ANALYZE SELECT date_trunc('hour', event_time) AS hour, country, count(*) AS events
 FROM events
 WHERE event_time >= TIMESTAMP '2026-10-23 00:00:00'
   AND event_time <  TIMESTAMP '2026-10-24 00:00:00'
 GROUP BY 1, 2" < /dev/null | grep -E 'Splits|Input:'
```

Ожидаемо:

```text
Input: 958604 rows (18.28MB), ... Splits: 1
```

Без предиката:

```bash
docker compose exec -T engine trino --catalog lake --schema clean --execute \
"EXPLAIN ANALYZE SELECT date_trunc('hour', event_time) AS hour, country, count(*) AS events
 FROM events GROUP BY 1, 2" < /dev/null | grep -E 'Splits|Input:'
```

Ожидаемо:

```text
Input: 12903558 rows (246.12MB), ... Splits: 48
```

Сказать:

> «Предикат по `event_time` отсекает 47 файлов из 48: читается одна партиция 2026-10-23. Строк на входе 958 604 вместо 12,9 млн, байт 18,28 МБ вместо 246,12 МБ».

## 3. Снимки и откат

Текущее состояние после обслуживания:

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT count(*) AS snapshots FROM "events$snapshots"' < /dev/null
```

Ожидаемо: `1` — после `expire_snapshots`.

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT count(*) AS files FROM "events$files"' < /dev/null
```

Ожидаемо: `25`.

Повторить опыт отката на текущем снимке:

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT snapshot_id FROM "events$snapshots" ORDER BY committed_at DESC LIMIT 1' < /dev/null
```

Запомнить `<snapshot_id>`, затем:

```bash
docker compose run --rm spark /opt/spark/bin/spark-sql --conf spark.ui.enabled=false \
  -e "INSERT INTO lake.clean.events SELECT * FROM lake.clean.events WHERE event_time >= TIMESTAMP '2026-10-23 00:00:00' AND event_time < TIMESTAMP '2026-10-24 00:00:00';" < /dev/null
```

Проверить:

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SELECT count(*) FROM events" < /dev/null
```

Будет `13 862 162` вместо `12 903 558`.

```bash
docker compose run --rm spark /opt/spark/bin/spark-sql --conf spark.ui.enabled=false \
  -e "SELECT count(*) FROM lake.clean.events VERSION AS OF <snapshot_id>;" < /dev/null
```

Ожидаемо: `12 903 558`.

```bash
docker compose run --rm spark /opt/spark/bin/spark-sql --conf spark.ui.enabled=false \
  -e "CALL lake.system.rollback_to_snapshot('clean.events', <snapshot_id>);" < /dev/null
```

После отката снова `12 903 558`.

В отчёте записан выполненный опыт: до ошибки `12 903 558`, после повторной вставки `13 862 162`, `VERSION AS OF 7207773274281230683` — `12 903 558`, откат создал снимок `5511190441525892557`.

## 4. Компакция

До компакции было 48 файлов, 2026-11-07 — 24 файла по ~1,58 МБ. После `rewrite_data_files`:

```bash
docker compose exec -T engine trino --catalog lake --schema clean --execute \
"SELECT partition.day_event_time_2 AS day, record_count, file_count, total_size
 FROM \"events\$partitions\"
 WHERE partition.day_event_time_2 IN (DATE '2026-11-06', DATE '2026-11-07', DATE '2026-11-08')
 ORDER BY day" < /dev/null
```

Ожидаемо:

```text
2026-11-06  1062791  1  37391158
2026-11-07  1063844  1  24761607
2026-11-08    34333  1   1257784
```

Сказать:

> «Компакция переписала только 2026-11-07: там было 24 файла. По умолчанию `rewrite_data_files` трогает партицию, где не меньше пяти файлов (`min-input-files = 5`); в остальных партициях по одному файлу. Всего файлов стало 25, объём — 423 930 281 байт».

## 5. Устаревание снимков

```bash
docker compose run --rm spark /opt/spark/bin/spark-sql --conf spark.ui.enabled=false \
  -e "CALL lake.system.expire_snapshots(table => 'clean.events', older_than => TIMESTAMP '2026-12-05 23:59:59', retain_last => 1);" < /dev/null
```

Ожидаемо: снимков `1`; объектов таблицы в bucket — 128. До устаревания было 50 снимков, 226 объектов, 484 673 025 байт; после — 128 объектов, 424 411 787 байт.

Проверить:

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute 'SELECT count(*) AS snapshots FROM "events$snapshots"' < /dev/null
```

## 6. Эволюция схемы

Столбец уже добавлен:

```bash
docker compose exec -T engine trino --catalog lake --schema clean \
  --execute "SELECT count(*) FROM events WHERE measurement_id IS NOT NULL" < /dev/null
```

Ожидаемо: `0` — у старых строк новое поле пусто.

Список файлов данных до и после `ALTER TABLE ... ADD COLUMN measurement_id` совпадал: 25 файлов, `diff` пустой. Файлы данных не переписаны.

Команда добавления (уже выполнена):

```sql
ALTER TABLE lake.clean.events ADD COLUMN measurement_id BIGINT;
```

## 7. Каталог и связи сервисов

```bash
grep -A 8 '^## lake.clean.events' CATALOG.md
grep -A 12 '^## Связи сервисов' CATALOG.md
```

Ожидаемо: строка таблицы `lake.clean.events` и связи DuckDB/Trino/Spark с Lakekeeper и S3.

## 8. Дополнительное задание

Не выполнялось: нужен отдельный опыт с двумя одновременными записями из Spark и DuckDB, разбором конфликта коммитов и возвратом таблицы откатом. Основное задание ЛР4 закрыто.

## Короткая речь

> «В ЛР4 я создал таблицу Iceberg `lake.clean.events` поверх очищенного слоя: схема события v1, скрытая партиция по дню `event_time`. Загрузил 25 суток — 12,9 млн строк; последние полные сутки 2026-11-07 загрузил 24 часовыми вставками. Trino читает таблицу: с предикатом на сутки — 1 split и 958 тыс. строк, без предиката — 48 splits и 12,9 млн. Показал ошибочную повторную вставку, чтение прошлого снимка через `VERSION AS OF` и откат `rollback_to_snapshot`. Компакция уменьшила число файлов с 48 до 25, переписав только партицию с 24 файлами. `expire_snapshots` оставил один снимок и уменьшил объекты таблицы с 226 до 128. Добавление `measurement_id` не переписало файлы данных: список файлов совпал, у старых строк поле пусто».
