SET VARIABLE day = coalesce(getvariable('day'), DATE '2026-10-21');
SET VARIABLE hour = coalesce(getvariable('hour'), -1);

DELETE FROM lake.clean.events
WHERE CAST(event_time AS DATE) = getvariable('day')
  AND (
      getvariable('hour') < 0
      OR EXTRACT(hour FROM event_time) = getvariable('hour')
  );

INSERT INTO lake.clean.events
SELECT
    event_key,
    event_time,
    received_at,
    source,
    sensor_id,
    sensor_type,
    pin,
    location_id,
    latitude,
    longitude,
    altitude,
    country,
    indoor,
    values,
    measurement_id
FROM read_parquet(
    's3://lake/clean/events/event_date=' || getvariable('day') || '/*.parquet'
)
WHERE
    getvariable('hour') < 0
    OR EXTRACT(hour FROM event_time) = getvariable('hour');
