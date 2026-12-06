ALTER TABLE core.events
DELETE WHERE toDate(event_time) = {day:Date}
SETTINGS mutations_sync = 2;

INSERT INTO core.events
SELECT
    event_key,
    event_time,
    received_at,
    source,
    measurement_id,
    sensor_id,
    sensor_type,
    pin,
    location_id,
    latitude,
    longitude,
    altitude,
    country,
    indoor,
    values
FROM stg.events
WHERE toDate(event_time) = {day:Date};

ALTER TABLE core.sensor_daily
DELETE WHERE day = {day:Date}
SETTINGS mutations_sync = 2;

INSERT INTO core.sensor_daily
    (sensor_id, day, sensor_type, country, latitude, longitude, location_id, events)
SELECT
    sensor_id,
    toDate(event_time) AS day,
    any(sensor_type) AS sensor_type,
    any(country) AS country,
    argMax(latitude, event_time) AS latitude,
    argMax(longitude, event_time) AS longitude,
    argMax(location_id, event_time) AS location_id,
    count() AS events
FROM core.events
WHERE toDate(event_time) = {day:Date}
GROUP BY sensor_id, day;

ALTER TABLE mart.events_hourly
DELETE WHERE toDate(hour) = {day:Date}
SETTINGS mutations_sync = 2;

ALTER TABLE mart.fact_events
DELETE WHERE toDate(event_time) = {day:Date}
SETTINGS mutations_sync = 2;

INSERT INTO mart.fact_events
    (event_key, event_time, sensor_id, country, measurement_id)
SELECT
    event_key,
    event_time,
    sensor_id,
    country,
    measurement_id
FROM core.events
WHERE toDate(event_time) = {day:Date};

ALTER TABLE mart.dim_time
DELETE WHERE date = {day:Date}
SETTINGS mutations_sync = 2;

INSERT INTO mart.dim_time
    (hour, date, hour_of_day)
SELECT DISTINCT
    toStartOfHour(event_time) AS hour,
    toDate(event_time) AS date,
    toHour(event_time) AS hour_of_day
FROM core.events
WHERE toDate(event_time) = {day:Date};

TRUNCATE TABLE mart.dim_sensor;

INSERT INTO mart.dim_sensor
    (sensor_id, sensor_type, country, latitude, longitude, location_id,
     valid_from, valid_to, is_current)
SELECT
    sensor_id,
    sensor_type,
    country,
    latitude,
    longitude,
    location_id,
    valid_from,
    if(valid_from = last_from, NULL, next_change - 1) AS valid_to,
    if(valid_from = last_from, 1, 0) AS is_current
FROM (
    SELECT
        *,
        leadInFrame(valid_from, 1) OVER (
            PARTITION BY sensor_id
            ORDER BY valid_from
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS next_change,
        max(valid_from) OVER (
            PARTITION BY sensor_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS last_from
    FROM (
        SELECT
            sensor_id,
            sensor_type,
            country,
            latitude,
            longitude,
            location_id,
            day AS valid_from,
            location_key
        FROM (
            SELECT
                sensor_id,
                sensor_type,
                country,
                latitude,
                longitude,
                location_id,
                day,
                lagInFrame(location_key) OVER (
                    PARTITION BY sensor_id
                    ORDER BY day
                    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                ) AS prev_key,
                location_key
            FROM (
                SELECT
                    sensor_id,
                    sensor_type,
                    country,
                    latitude,
                    longitude,
                    location_id,
                    day,
                    ifNull(
                        toString(location_id),
                        concat(
                            ifNull(latitude, ''), '|',
                            ifNull(longitude, '')
                        )
                    ) AS location_key
                FROM core.sensor_daily
            )
        )
        WHERE prev_key IS NULL OR prev_key != location_key
    )
);
