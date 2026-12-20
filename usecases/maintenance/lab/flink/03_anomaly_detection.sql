-- 03_anomaly_detection.sql
-- ============================================================================
-- Single long-running INSERT — paste the whole file and click Run.
-- Status goes to Running and stays there. DO NOT stop it manually.
-- Run order: 01 → 02 → 03 (this file)
-- ============================================================================
-- Three layers:
--   windowed_sensors  AVG sensor readings into 10s TUMBLE windows
--   anomaly_results   Apply auto-ARIMA anomaly detection per (machine, sensor)
--                     minTrainingSize=15 → ~2.5 min warmup before alerts appear
--   final SELECT      Compute anomaly_score [0,1] and filter to genuine outliers:
--                     is_anomaly=TRUE AND score > 0.95 (deviation > 95% of the
--                     ARIMA confidence band). Tune the threshold to control
--                     alert sensitivity — higher = fewer but more severe alerts.

INSERT INTO `equipment-alerts`
WITH windowed_sensors AS (
    SELECT
        machine_id,
        sensor_type,
        unit,
        facility,
        window_time,
        AVG(`value`) AS avg_value
    FROM TABLE(
        TUMBLE(TABLE `sensor-readings`, DESCRIPTOR(event_time), INTERVAL '10' SECONDS)
    )
    GROUP BY machine_id, sensor_type, unit, facility, window_start, window_end, window_time
),
anomaly_results AS (
    SELECT
        machine_id,
        sensor_type,
        avg_value,
        unit,
        facility,
        window_time,
        ML_DETECT_ANOMALIES(
            avg_value,
            window_time,
            JSON_OBJECT('minTrainingSize' VALUE 15)
        ) OVER (
            PARTITION BY machine_id, sensor_type
            ORDER BY window_time
            RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS anomaly
    FROM windowed_sensors
)
SELECT
    machine_id,
    sensor_type,
    avg_value       AS `value`,
    unit,
    LEAST(1.0, ABS(avg_value - anomaly.forecast_value) /
         NULLIF(anomaly.upper_bound - anomaly.lower_bound, 0)) AS anomaly_score,
    anomaly.is_anomaly AS is_anomaly,
    window_time     AS event_time,
    facility,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS detected_at
FROM anomaly_results
WHERE anomaly.is_anomaly = TRUE
  AND ABS(avg_value - anomaly.forecast_value)
        / NULLIF(anomaly.upper_bound - anomaly.lower_bound, 0) > 0.95;
