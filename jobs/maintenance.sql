SELECT snapshot_id, committed_at, operation
FROM lake.clean.events.snapshots
ORDER BY committed_at;

SELECT count(*) AS files, sum(file_size_in_bytes) AS bytes
FROM lake.clean.events.files;

SELECT count(*) AS rows
FROM lake.clean.events VERSION AS OF 7207773274281230683;

CALL lake.system.rollback_to_snapshot('clean.events', 7207773274281230683);

CALL lake.system.rewrite_data_files(table => 'clean.events');

CALL lake.system.expire_snapshots(
    table => 'clean.events',
    older_than => TIMESTAMP '2026-12-05 23:59:59',
    retain_last => 1
);

ALTER TABLE lake.clean.events ADD COLUMN measurement_id BIGINT;
