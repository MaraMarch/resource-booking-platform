CREATE DATABASE IF NOT EXISTS booking_analytics;

CREATE TABLE IF NOT EXISTS booking_analytics.dim_resources
(
    resource_id   String,
    name          String,
    resource_type LowCardinality(String),
    location      String,
    capacity      UInt16,
    updated_at    DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY resource_id;

CREATE TABLE IF NOT EXISTS booking_analytics.booking_events
(
    event_id         UUID,
    booking_id       String,
    user_id          String,
    resource_id      String,
    resource_type    LowCardinality(String),
    event_type       LowCardinality(String),
    slot_start       DateTime,
    slot_end         DateTime,
    duration_minutes UInt16,
    event_time       DateTime DEFAULT now(),
    reason           String DEFAULT ''
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (resource_id, event_time, event_id);
