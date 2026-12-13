CREATE DATABASE IF NOT EXISTS lake_ice
ENGINE = DataLakeCatalog('http://catalog:8181/catalog', 'studentaccess', 'studentsecretkey')
SETTINGS catalog_type = 'rest', storage_endpoint = 'http://s3:9000/lake', warehouse = 'lake';

CREATE OR REPLACE VIEW mart.events_rt AS
SELECT
    day,
    hour,
    country,
    events,
    sensors,
    sum_p1
FROM lake_ice.`clean.events_rt`;
