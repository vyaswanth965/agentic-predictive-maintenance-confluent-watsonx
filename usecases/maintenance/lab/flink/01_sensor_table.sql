-- 01_sensor_table.sql
-- ============================================================================
-- IMPORTANT — RUN EACH STATEMENT SEPARATELY
-- ============================================================================
-- Confluent Cloud Flink's SQL workspace only accepts ONE statement per Run
-- click. This file contains TWO `ALTER TABLE` statements. You must:
--
--   1. Paste only the first ALTER, click Run, wait for "Statement succeeded"
--   2. Clear the editor (or highlight only the second statement)
--   3. Paste the second ALTER, click Run
--
-- Trying to run both at once gives:
--   "Only a single statement is supported at a time."
-- ============================================================================
--
-- Prerequisite: the simulator must have published at least one message so
-- that `sensor-readings-value` exists in Schema Registry, otherwise Flink
-- sees the topic as raw `key BYTES / val BYTES` and these ALTERs fail.
-- Verify with `DESCRIBE \`sensor-readings\`;` — you should see typed columns.

ALTER TABLE `sensor-readings`                                                                                                                           
      ADD event_time AS `$rowtime`;

ALTER TABLE `sensor-readings`
    MODIFY WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND;
