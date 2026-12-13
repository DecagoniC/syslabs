CREATE DATABASE IF NOT EXISTS lake_ice
ENGINE = DataLakeCatalog('http://catalog:8181/catalog', 'studentaccess', 'studentsecretkey')
SETTINGS catalog_type = 'rest', storage_endpoint = 'http://s3:9000/lake', warehouse = 'lake';

ALTER TABLE mart.events_hourly
    ADD COLUMN IF NOT EXISTS sensors UInt64 DEFAULT 0;

ALTER TABLE mart.events_hourly
    ADD COLUMN IF NOT EXISTS sum_p1 Float64 DEFAULT 0;

ALTER TABLE mart.events_hourly
    DELETE WHERE toDate(hour) = {day:Date}
    SETTINGS mutations_sync = 2;

INSERT INTO mart.events_hourly (hour, country, events, sensors, sum_p1)
SELECT
    toDateTime(hour) AS hour,
    country,
    toUInt64(events) AS events,
    toUInt64(sensors) AS sensors,
    toFloat64(sum_p1) AS sum_p1
FROM lake_ice.`clean.events_hourly`
WHERE day = {day:Date};
