SELECT
    'stream' AS path,
    sum(events) AS events,
    sum(sensors) AS sensors,
    sum(sum_p1) AS sum_p1
FROM lake_ice.`clean.events_rt`
WHERE day = {day:Date}

UNION ALL

SELECT
    'batch' AS path,
    sum(events) AS events,
    sum(sensors) AS sensors,
    sum(sum_p1) AS sum_p1
FROM lake_ice.`clean.events_hourly`
WHERE day = {day:Date};

SELECT
    coalesce(s.hour, b.hour) AS hour,
    coalesce(s.country, b.country) AS country,
    s.events AS stream_events,
    b.events AS batch_events
FROM lake_ice.`clean.events_rt` AS s
FULL OUTER JOIN lake_ice.`clean.events_hourly` AS b
    ON s.hour = b.hour AND s.country = b.country
WHERE coalesce(s.day, b.day) = {day:Date}
ORDER BY hour, country;
