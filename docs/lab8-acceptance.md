# ЛР8. Чеклист по приёмке

Перед проверкой:

```bash
docker compose --profile lab7 stop
docker compose --profile lab8 up -d
docker compose ps -a
```

## 1. Поток пишет в lake.clean.events_rt, витрина отдаёт панели

**Что проверяем:** Flink читает тему, пишет `lake.clean.events_rt`; `mart.events_rt` отдаёт данные в Superset.

```bash
curl -s http://localhost:8083/jobs/overview; echo
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT hour, country, events, sensors, sum_p1 FROM mart.events_rt ORDER BY hour, country"
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() AS rows, sum(events) AS events FROM mart.events_rt"
```

Ожидаемо: Flink-задание в состоянии `RUNNING`; 6 строк, 45 360 событий.

В Superset открыть `http://localhost:8088` → `Датчики sensor.community` → график «Поток: события по часам»; обновление раз в минуту.

## 2. Окно и watermark обоснованы задержкой

**Что проверяем:** размеры окна и watermark выбраны по измеренной задержке, а не произвольно.

```bash
docker compose run --rm -T duckdb -init init.sql < jobs/latency.sql
grep -nE "WATERMARK|INTERVAL '1' HOUR|INTERVAL '10' MINUTE" jobs/stream.sql
```

Ожидаемо: p50 **185,2 с**, p95 **322,0 с**, p99 **346,2 с**; окно 1 час, watermark 10 минут (больше p99).

## 3. Позднее событие отправлено и объяснено

**Что проверяем:** событие старше watermark попадает в тему, но не в закрытое окно.

```bash
.venv/bin/python jobs/late_event.py --topic sensors-events-replay --hours-back 2
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT count() AS rows, sum(events) AS events FROM mart.events_rt"
```

Ожидаемо: событие отправлено; в `mart.events_rt` по-прежнему 6 строк / 45 360 событий — окно закрыто, событие отброшено по watermark.

## 4. Поток сравнён с пакетным счётом

**Что проверяем:** поток и батч за одни сутки сравниваются по часам и странам, расхождение объяснено.

```bash
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT hour, country, events FROM mart.events_hourly
           WHERE hour IN (toDateTime('2026-11-07 11:00:00'), toDateTime('2026-11-07 12:00:00'))
           ORDER BY hour, country"
docker compose exec -T warehouse clickhouse-client -u student --password student \
  --query "SELECT hour, country, events FROM mart.events_rt ORDER BY hour, country"
```

Ожидаемо: час 12 — поток 43 890, батч 44 392, разница **502 события (1,13 %)**. Причина: поток получает только выбранный час сырья, батч считает весь день; плюс границы окон и поздние события.

## 5. Каталог дополнен реальным временем и связями

**Что проверяем:** в каталоге есть наборы `lake.clean.events_rt` и `mart.events_rt`, связи потокового движка.

```bash
grep -A 8 '^## lake.clean.events_rt' CATALOG.md
grep -A 8 '^## mart.events_rt' CATALOG.md
grep -A 8 '^### stream' CATALOG.md
```

Ожидаемо: строки realtime-наборов и связи `stream → broker`, `stream → registry`, `stream → S3`, `stream → catalog`.

## Дополнительное задание

Выполнено частично: checkpoint’ы Flink создаются, восстановление из `chk-5` запускается, дублей в таблице нет; полный перезапуск стенда с восстановлением задания не выполнялся.
