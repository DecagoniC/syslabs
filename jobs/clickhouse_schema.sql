CREATE DATABASE IF NOT EXISTS stg;
CREATE DATABASE IF NOT EXISTS core;
CREATE DATABASE IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS stg.events (
    event_key String,
    event_time DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    source LowCardinality(String),
    measurement_id Nullable(Int64),
    sensor_id Int64,
    sensor_type Nullable(String),
    pin Nullable(String),
    location_id Nullable(Int64),
    latitude Nullable(String),
    longitude Nullable(String),
    altitude Nullable(String),
    country LowCardinality(Nullable(String)),
    indoor Nullable(Int32),
    values Map(String, String)
) ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (event_time, sensor_id, event_key);

CREATE TABLE IF NOT EXISTS core.events (
    event_key String,
    event_time DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    source LowCardinality(String),
    measurement_id Nullable(Int64),
    sensor_id Int64,
    sensor_type Nullable(String),
    pin Nullable(String),
    location_id Nullable(Int64),
    latitude Nullable(String),
    longitude Nullable(String),
    altitude Nullable(String),
    country LowCardinality(Nullable(String)),
    indoor Nullable(Int32),
    values Map(String, String)
) ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (event_time, sensor_id, event_key);

CREATE TABLE IF NOT EXISTS core.sensor_daily (
    sensor_id Int64,
    day Date,
    sensor_type Nullable(String),
    country LowCardinality(Nullable(String)),
    latitude Nullable(String),
    longitude Nullable(String),
    location_id Nullable(Int64),
    events UInt64
) ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (sensor_id, day);

CREATE TABLE IF NOT EXISTS mart.fact_events (
    event_key String,
    event_time DateTime64(3, 'UTC'),
    sensor_id Int64,
    country LowCardinality(Nullable(String)),
    measurement_id Nullable(Int64)
) ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, sensor_id, event_key);

CREATE TABLE IF NOT EXISTS mart.dim_sensor (
    sensor_id Int64,
    sensor_type Nullable(String),
    country LowCardinality(Nullable(String)),
    latitude Nullable(String),
    longitude Nullable(String),
    location_id Nullable(Int64),
    valid_from Date,
    valid_to Nullable(Date),
    is_current UInt8
) ENGINE = ReplacingMergeTree
ORDER BY (sensor_id, valid_from);

CREATE TABLE IF NOT EXISTS mart.dim_time (
    hour DateTime,
    date Date,
    hour_of_day UInt8
) ENGINE = ReplacingMergeTree
ORDER BY hour;

CREATE TABLE IF NOT EXISTS mart.events_hourly (
    hour DateTime,
    country LowCardinality(String),
    events UInt64
) ENGINE = SummingMergeTree
ORDER BY (hour, country);

CREATE MATERIALIZED VIEW IF NOT EXISTS mart.events_hourly_mv
TO mart.events_hourly
AS
SELECT
    toStartOfHour(event_time) AS hour,
    ifNull(country, '') AS country,
    count() AS events
FROM mart.fact_events
GROUP BY hour, country;
