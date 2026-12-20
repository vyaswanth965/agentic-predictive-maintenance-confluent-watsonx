-- 03_alerts_table.sql
-- ============================================================================
-- Paste the whole file and click Run once. Wait for "Statement succeeded".
-- Run order: 01 → 03 (this file) → 02
-- ============================================================================
-- Creates the `equipment-alerts` sink table in Flink and the underlying Kafka
-- topic. Do NOT create this topic manually in Confluent Cloud — let Flink
-- create it here so the column types (including TIMESTAMP) are registered
-- correctly in Schema Registry.

CREATE TABLE `equipment-alerts` (
    machine_id    STRING,
    sensor_type   STRING,
    `value`       DOUBLE,
    unit          STRING,
    anomaly_score DOUBLE,
    is_anomaly    BOOLEAN,
    event_time    TIMESTAMP(3),
    facility      STRING,
    detected_at   TIMESTAMP(3)
) WITH (
    'value.format' = 'json-registry'
);
