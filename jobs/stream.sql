SET 'execution.runtime-mode' = 'streaming';
SET 'table.exec.emit.early-fire.enabled' = 'false';
SET 'table.exec.emit.late-fire.enabled' = 'false';
SET 'execution.attached' = 'false';
SET 'execution.checkpointing.interval' = '60s';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'state.checkpoints.dir' = 'file:///opt/flink/state/checkpoints';
SET 'pipeline.name' = 'events_rt';

CREATE CATALOG lake WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = 'http://catalog:8181/catalog',
    'warehouse' = 'lake',
    'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
    's3.endpoint' = 'http://s3:9000',
    's3.path-style-access' = 'true',
    's3.access-key-id' = 'studentaccess',
    's3.secret-access-key' = 'studentsecretkey',
    'client.region' = 'stand'
);

USE CATALOG lake;

CREATE DATABASE IF NOT EXISTS clean;

CREATE TABLE IF NOT EXISTS clean.events_rt (
    `day` DATE,
    `hour` TIMESTAMP(3),
    country STRING,
    events BIGINT,
    sensors BIGINT,
    sum_p1 DOUBLE
) PARTITIONED BY (`day`)
WITH (
    'format-version' = '2',
    'write.format.default' = 'parquet'
);

CREATE TEMPORARY TABLE events_src (
    event_key STRING,
    event_time TIMESTAMP(3),
    received_at TIMESTAMP(3),
    source STRING,
    measurement_id BIGINT,
    sensor_id BIGINT,
    sensor_type STRING,
    pin STRING,
    location_id BIGINT,
    latitude STRING,
    longitude STRING,
    altitude STRING,
    country STRING,
    indoor INT,
    `values` MAP<STRING, STRING>,
    WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'sensors-events-replay',
    'properties.bootstrap.servers' = 'broker:9092',
    'properties.group.id' = 'stream-lr8c',
    'scan.startup.mode' = 'earliest-offset',
    'scan.watermark.idle-timeout' = '1 min',
    'format' = 'avro-confluent',
    'avro-confluent.url' = 'http://registry:8081'
);

INSERT INTO clean.events_rt
SELECT
    CAST(window_start AS DATE) AS `day`,
    window_start AS `hour`,
    COALESCE(country, '') AS country,
    COUNT(*) AS events,
    COUNT(DISTINCT sensor_id) AS sensors,
    SUM(TRY_CAST(`values`['P1'] AS DOUBLE)) AS sum_p1
FROM TABLE(
    TUMBLE(TABLE events_src, DESCRIPTOR(event_time), INTERVAL '1' HOUR)
)
GROUP BY window_start, window_end, country;
