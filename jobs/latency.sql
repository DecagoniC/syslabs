SELECT
    count(*) AS events,
    round(quantile_cont(delay, 0.5), 1) AS p50_s,
    round(quantile_cont(delay, 0.95), 1) AS p95_s,
    round(quantile_cont(delay, 0.99), 1) AS p99_s
FROM (
    SELECT date_diff('millisecond', event_time, received_at) / 1000.0 AS delay
    FROM read_json_auto(
        's3://lake/raw/stream/dt=2026-11-07/**/*.jsonl.gz',
        columns = {
            event_time: 'TIMESTAMP',
            received_at: 'TIMESTAMP'
        },
        hive_partitioning = false
    )
);
