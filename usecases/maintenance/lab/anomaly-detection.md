# 🕵️‍♂️ Lab: Anomaly Detection

### Overview

By the end of this step, you will have configured the `sensor-readings` table with event time semantics, created the `equipment-alerts` sink table, and deployed a continuous streaming query that detects anomalies using machine learning.

This step results in:

- A `sensor-readings` table configured with event time and watermarking
- An `equipment-alerts` table ready to receive anomaly alerts
- A running Flink SQL job that processes sensor data and detects anomalies using ARIMA
- Real-time alerts flowing to the `equipment-alerts` topic

<details>
<summary><b>Key Concepts</b></summary>
<br>

* **Flink:** A stream-processing engine that executes continuous SQL queries against live streams of data.
* **Watermark:** A mechanism that Flink uses to track the progress of event time. They act as metadata markers to tell the system that no more events with an earlier timestamp are expected to arrive.
* **Tumbling Window:** A function that divides a continuous stream of events into discrete, non-overlapping chunks based on a fixed time interval. Each event belongs to exactly one window.
* **ARIMA:** AutoRegressive Integrated Moving Average. A statistical model used for forecasting and anomaly detection on time series data. In this lab, it identifies unexpected deviations in the live sensor readings.

</details>

---

## Learning Objectives

By completing this step, you will learn how to:

- Configure event time and watermarking for time-based stream processing
- Create Kafka-backed tables in Flink with Schema Registry integration
- Implement tumbling windows for time-based aggregation
- Apply machine learning (ARIMA) for anomaly detection in streaming SQL
- Filter and route anomalies to downstream systems
- Manage long-running streaming queries in Confluent Cloud Flink

---

## Prerequisites

Before starting, you should have:

- **Confluent Cloud environment** with Flink compute pool provisioned (completed in Lab 1)
- **Running simulator** that publishes sensor data to the `sensor-readings` topic
- **Schema Registry** with the `sensor-readings-value` schema registered (auto-registered by the simulator on first publish)
- **Kafka topics** created: `sensor-readings` (4 partitions)

> **Verify prerequisites:** Before starting, ensure the simulator has published at least one message. Check with `confluent kafka topic describe sensor-readings` or verify in the Confluent Cloud UI that the topic shows messages and Schema Registry has the `sensor-readings-value` schema.

![part_2](../assets/confluent-setup/Part2_3.png)

---

## What You'll Build

Three Flink SQL components that work together:

| Component | Type | Purpose |
|---|---|---|
| Event time configuration | ALTER TABLE | Add computed event time column and watermark to `sensor-readings` |
| Equipment alerts table | CREATE TABLE | Define sink table schema for anomaly alerts |
| Anomaly detection query | INSERT INTO | Continuous streaming job that detects and writes anomalies |

**Architecture:**

```
┌─────────────┐     ┌──────────────────┐     ┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐     
│  Simulator  │────▶│ sensor-readings  │────▶│     Anomaly     │────▶│      Flink -    │────▶│    Orchestrate  │
│             │     │     (Topic)      │     │     Injected    │     │    ML Anomaly   │     │     (Agents)    │   
└─────────────┘     └──────────────────┘     └─────────────────┘     │    Detection    │     └─────────────────┘
                                                                     └─────────────────┘        
                                                                              │
                                                                              ▼
                                                                      ┌─────────────────┐
                                                                      │ equipment-alerts│
                                                                      │     (Topic)     │
                                                                      └─────────────────┘
```

---

## 📝 Step 1 Instructions

### 1.1: Open Flink SQL Workspace

**What you'll do:** Access the Flink SQL editor where you'll run all SQL statements.

1. Sign in to [Confluent Cloud](https://confluent.cloud)

2. Navigate to your **maintenance-demo** environment

3. Click **Flink** in the left sidebar, then **Compute pools**

4. Click **Open SQL Workspace**

   > 💡 **Workspace behavior:** Confluent Cloud Flink's SQL workspace accepts **only ONE statement per Run click**. For files with multiple statements (like Step 1.2), you must run each statement separately.

![part_2](../assets/confluent-setup/part2_0.png)
---

### 1.2: Add Event Time Column

**What you'll do:** Add a computed column that converts the `timestamp` field to Flink's event time format.

> **Why event time?** Flink needs to understand when sensor readings actually occurred (not when they were processed) to correctly window data and handle late arrivals. The `timestamp` field in your sensor data is a string or long — this ALTER converts it to a proper TIMESTAMP type that Flink can use for time-based operations.

1. In the SQL editor, paste the **first ALTER statement**:

   ```sql
   ALTER TABLE `sensor-readings`
   ADD event_time AS `$rowtime`;
   ```

2. Click **Run**

![part_2](../assets/confluent-setup/part2_1.png)

3. Wait for **Success** message

---

### 1.3: Configure Watermark Strategy

**What you'll do:** Tell Flink how to handle late-arriving data with a 2-second tolerance window.

> **Why watermarks?** In distributed systems, data doesn't always arrive in perfect time order. A watermark tells Flink "I'm confident all data up to time T-2 seconds has arrived." This allows Flink to close windows and emit results without waiting forever for stragglers. The 2-second tolerance balances real-time responsiveness with handling minor network delays.

1. **Clear the editor** (or highlight only the next statement)

2. Paste the **second ALTER statement**:

   ```sql
   ALTER TABLE `sensor-readings`
   MODIFY WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND;
   ```

3. Click **Run** 

![part_2](../assets/confluent-setup/part2_2.png)

4. Wait for **Success** message

---

### 1.4: Verify Table Configuration

**What you'll do:** Confirm the event time column and watermark were added successfully.

1. In the SQL editor, paste:

   ```sql
   DESCRIBE `sensor-readings`;
   ```

2. Click **Run**

![part_2](../assets/confluent-setup/part2_4.png)

3. **Expected output:** You should see:
   - An `event_time` column with type `TIMESTAMP_LTZ(3) *ROWTIME*`
   - A watermark configuration showing `event_time - INTERVAL '2' SECOND`
   - All original columns: `machine_id`, `sensor_type`, `value`, `unit`, `facility`, `timestamp`

> **Troubleshooting:** If you see `key BYTES` and `value BYTES` instead of typed columns, the Schema Registry doesn't have the schema yet. Verify the simulator is running and has published at least one message.

---

### 1.5: Create Equipment Alerts Table

**What you'll do:** Create the Kafka-backed table where detected anomalies will be written.

> **Why a separate table?** The `equipment-alerts` table serves as both a Flink sink and a Kafka topic. Downstream consumers (Orchestrate agents, dashboards, email systems) read from this topic to react to anomalies. The schema defines what information each alert contains: which machine, what sensor, the anomaly score, timestamps for tracking, etc.

1. In the SQL editor, paste the **entire CREATE TABLE statement**:

   ```sql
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
   ```

2. Click **Run** (this file has only one statement, so a single Run is fine)

   ![part_2](../assets/confluent-setup/part2_13.png)

4. Wait for **Success** message

---

### 1.6: Verify Table Creation

**What you'll do:** Confirm the alerts table exists and has the correct schema.

1. Check that the table was created:

   ```sql
   SHOW TABLES;
   ```

2. Click **Run**

3. **Expected output:** You should see both `sensor-readings` and `equipment-alerts` in the list

![part_2](../assets/confluent-setup/part2_5.png)

4. Verify the schema:

   ```sql
   DESCRIBE `equipment-alerts`;
   ```

5. Click **Run**

6. **Expected output:** Nine columns matching the CREATE TABLE definition

![part_2](../assets/confluent-setup/part2_6.png)

---

### Understanding the Alert Schema

**What each column means:**

| Column | Type | Purpose |
|--------|------|---------|
| `machine_id` | STRING | Identifies which machine (e.g., "compressor-01") |
| `sensor_type` | STRING | Type of sensor (temperature, vibration, pressure) |
| `value` | DOUBLE | The actual sensor reading that triggered the alert |
| `unit` | STRING | Measurement unit (°C, mm/s, psi) |
| `anomaly_score` | DOUBLE | ML model's confidence score (forecast value from ARIMA) |
| `is_anomaly` | BOOLEAN | Whether this is classified as an anomaly (always TRUE in output) |
| `event_time` | TIMESTAMP(3) | When the sensor reading occurred (from the window) |
| `facility` | STRING | Which facility (plant-north, plant-south) |
| `detected_at` | TIMESTAMP(3) | When Flink detected the anomaly (processing time) |

> **Schema Registry integration:** The `'value.format' = 'json-registry'` setting means Flink will auto-register the schema for this table in Schema Registry. Downstream consumers can use this schema to deserialize messages without hardcoding the structure.

---

### 1.7: Deploy the Anomaly Detection Query

**What you'll do:** Create a continuous INSERT query that processes sensor data, applies machine learning, and writes anomalies to the alerts table.

> **This is a long-running job:** Unlike the previous statements that complete immediately, this INSERT query will show status **Running** and stay that way indefinitely. That's expected — it's a streaming job that continuously processes new data. **DO NOT stop it** unless you want anomaly detection to halt.

1. In the SQL editor, paste the **entire INSERT statement**:

   ```sql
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
   ```

2. Click **Run**

![part_2](../assets/confluent-setup/part2_12.png)

4. **Expected behavior:** Status changes to **Running** (not "Succeeded" or "Success")

5. **Leave it running** — this is your anomaly detection engine

---

### 1.8: Understanding the Query Logic

**The query has three layers:**

### Layer 1: Windowed Aggregation (`windowed_sensors` CTE)

```sql
FROM TABLE(
    TUMBLE(TABLE `sensor-readings`, DESCRIPTOR(event_time), INTERVAL '10' SECONDS)
)
GROUP BY machine_id, sensor_type, unit, facility, window_start, window_end, window_time
```

- **TUMBLE**: Creates non-overlapping 10-second windows
- **AVG(`value`)**: Smooths out noise by averaging readings in each window
- **GROUP BY**: Separate windows per machine and sensor type (e.g., compressor-01's temperature gets its own window series)

> **Why 10 seconds?** Balances responsiveness with statistical stability. Shorter windows (5s) are more reactive but noisier. Longer windows (30s) are smoother but slower to detect issues.

### Layer 2: ML Anomaly Detection (`anomaly_results` CTE)

```sql
ML_DETECT_ANOMALIES(
    avg_value,
    window_time,
    JSON_OBJECT('minTrainingSize' VALUE 15)
) OVER (
    PARTITION BY machine_id, sensor_type
    ORDER BY window_time
    RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
) AS anomaly
```

**ARIMA Parameters:**
- `minTrainingSize: 15` — Needs 15 data points (~2.5 minutes of 10s windows) to warm up before detecting anomalies

**OVER Clause:**
- `PARTITION BY machine_id, sensor_type` — Separate ARIMA model per sensor (compressor-01 temperature has different patterns than pump-03 vibration)
- `ORDER BY window_time` — Process windows in chronological order
- `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` — Use all historical data to train the model

> **Model output:** The `anomaly` object contains:
> - `is_anomaly` (BOOLEAN) — Model's binary classification
> - `forecast_value` (DOUBLE) — What the model predicted
> - `upper_bound` / `lower_bound` (DOUBLE) — Confidence interval bounds

### Layer 3: Filtering and Output

**Two-stage filter:**
1. `is_anomaly = TRUE` — Model flagged it as anomalous
2. **Greater than .95** 

> **Why the extra filter?** Reduces false positives. The model might flag minor deviations as anomalies, but we only alert when the value is significantly outside the expected range.

---

## 1.9: Testing Your Implementation

### Inject an Anomaly 

**What you'll do:** If you followed the steps in [confluent-overview](./confluent-overview.md) the simulator with anomaly injection capability, trigger a test anomaly. 

1. Start by navigating to your application: [http://localhost:8501](http://localhost:8501)

2. Then choose which machine and sensor you would like to work with:

> We chose **compressor-01** and **temperature**

3. Then choose your intensity level between **1 and 5**

4. Then click **Inject**

![part_2](../assets/confluent-setup/part2_7.png)


---

## 1.10: Query for Alerts

**What you'll do:** Check if anomalies are being detected and written to the alerts table.

1. Navigate back to your Flink SQL Workspace and click on the `+` icon

![part_2](../assets/confluent-setup/part2_8.png)


2. Then in the SQL editor, paste:

   ```sql
   SELECT * FROM `equipment-alerts` LIMIT 10;
   ```

3. Click **Run**

![part_2](../assets/confluent-setup/part2_9.png)

> **No alerts yet?** This is normal during the warm-up period. The ARIMA model needs `minTrainingSize: 15` data points (15 windows × 10 seconds = 2.5 minutes) before it can detect anomalies. Wait 2.5 minutes and re-run the query. Also make sure to inject anomalies using the steps above after warm up.

---

## Next

→ [maintenance-agent](./maintenance-agent.md) — set up the Agentic component, here you will connect Confluent to with Agentic AI in watsonx Orchestrate to showcase how real-time agents can triage machinary failure.

---

## 🔗 Resources

- [Flink SQL Reference](https://docs.confluent.io/cloud/current/flink/reference/overview.html)
- [ML Documentation](https://docs.confluent.io/cloud/current/ai/builtin-functions/detect-anomalies.html#ml-detect-anomalies)
