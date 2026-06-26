CREATE DATABASE IF NOT EXISTS backblaze;

CREATE TABLE IF NOT EXISTS backblaze.smart_metrics
(
    date Date,
    serial_number String,
    model String,
    capacity_bytes UInt64,
    failure UInt8,
    datacenter String,
    cluster_id String,
    vault_id String,
    pod_id String,
    pod_slot_num Nullable(UInt8),
    is_legacy_format String,
    smart_5_raw Nullable(UInt64),
    smart_9_raw Nullable(UInt64),
    smart_192_raw Nullable(UInt64),
    smart_193_raw Nullable(UInt64),
    smart_194_raw Nullable(UInt64),
    smart_196_raw Nullable(UInt64),
    smart_197_raw Nullable(UInt64),
    smart_198_raw Nullable(UInt64),
    smart_199_raw Nullable(UInt64),
    smart_240_raw Nullable(UInt64)
)

ENGINE = MergeTree()

PARTITION BY toYYYYMM(date)

ORDER BY
(
    serial_number,
    date
);