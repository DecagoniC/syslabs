ALTER TABLE mart.events_hourly
    ADD COLUMN IF NOT EXISTS sensors UInt64 DEFAULT 0;

ALTER TABLE mart.events_hourly
    ADD COLUMN IF NOT EXISTS sum_p1 Float64 DEFAULT 0;

DROP TABLE IF EXISTS mart.events_hourly_mv;

CREATE MATERIALIZED VIEW mart.events_hourly_mv
TO mart.events_hourly
AS
SELECT
    toStartOfHour(event_time) AS hour,
    ifNull(country, '') AS country,
    count() AS events,
    0 AS sensors,
    0 AS sum_p1
FROM mart.fact_events
GROUP BY hour, country;
