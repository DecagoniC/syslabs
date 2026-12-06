ALTER TABLE stg.events
DELETE WHERE toDate(event_time) = {day:Date}
SETTINGS mutations_sync = 2;

INSERT INTO stg.events
SELECT
    event_key,
    toDateTime64(event_time, 3, 'UTC'),
    toDateTime64(received_at, 3, 'UTC'),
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
FROM s3(
    concat(
        'http://s3:9000/lake/clean/events/event_date=',
        toString({day:Date}),
        '/*.parquet'
    ),
    'studentaccess',
    'studentsecretkey',
    'Parquet'
);
