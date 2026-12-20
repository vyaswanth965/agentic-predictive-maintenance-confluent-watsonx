# Run the Demo

This is the final guide in the manual setup chain. By the end, the full
pipeline is live: sensor data flows through Kafka, Flink ML detects
anomalies, the bridge consumer fires the triage agent, and the dashboard
shows the run end-to-end.

The flow:

| Phase | What you do | What gets produced |
|---|---|---|
| **Part 1** | Start the sensor simulator from the admin panel | `sensor-readings` topic populating; Schema Registry has the JSON schema |
| **Part 2** | Submit 3 Flink SQL files in the Confluent Cloud workspace | `sensor-readings` gains an `event_time` column + watermark; `equipment-alerts` table created with schema; long-running ARIMA streaming job started |
| **Part 3** | Trigger an anomaly inject from the dashboard | First end-to-end alert fully visible in the dashboard's *Agent activity* panel |

## Table of contents

- [Prerequisites](#prerequisites)
- [Part 1 — Start the simulator](#part-1--start-the-simulator)
- [Part 2 — Run the Flink ML SQL](#part-2--run-the-flink-ml-sql)
  - [2.1 Open the Flink workspace](#21-open-the-flink-workspace)
  - [2.2 Run `01_sensor_table.sql` (two ALTERs, one at a time)](#22-run-01_sensor_tablesql-two-alters-one-at-a-time)
  - [2.3 Run `03_alerts_table.sql`](#23-run-03_alerts_tablesql)
  - [2.4 Run `02_anomaly_detection.sql` (long-running)](#24-run-02_anomaly_detectionsql-long-running)
- [Part 3 — Trigger an alert and watch the agent fire](#part-3--trigger-an-alert-and-watch-the-agent-fire)
  - [3.1 Inject an anomaly](#31-inject-an-anomaly)
  - [3.2 Watch the pipeline](#32-watch-the-pipeline)
  - [3.3 Verify the email landed (optional)](#33-verify-the-email-landed-optional)
- [Demo complete](#demo-complete)
- [What to try next](#what-to-try-next)
- [If something breaks](#if-something-breaks)

## Prerequisites

You should have finished:

1. [IBM Cloud Setup](./ibm-cloud-setup.md) — IBM Cloud API key, SSH key, watsonx Orchestrate instance.
2. [Confluent Setup](../lab/confluent-overview.md) — Confluent environment, Kafka cluster, API keys, Schema Registry, the two topics, and a Flink compute pool.
3. [Orchestrate Setup](./orchestrate-setup.md) — both agents wired up, all tools attached, all 4 Code Engine apps deployed and reachable. The most important `.env` value coming out of that step is **`APP_URL`** (the dashboard) — you'll use it throughout this guide.

Quick state check before you start:

```bash
# 1. All four CE apps are Ready:
ibmcloud ce app list
# expect: investigator-api, simulator, app, bridge — all "Ready"

# 2. Schema Registry sees no `sensor-readings-value` yet
#    (the simulator hasn't published its first message — that's normal):
curl -u "$CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET" \
    "$CONFLUENT_SCHEMA_REGISTRY_URL/subjects" | jq
# expect: [] or only unrelated subjects from prior tenants
```

## Part 1 — Start the simulator

The deployed `simulator` Code Engine app is alive but its producer thread
is gated on a `running` flag that defaults to `false`. The dashboard's
admin page has a button that flips the flag.

Open the admin panel at **`$APP_URL/Admin`** in a browser.

Under the **Simulator** heading, you'll see a *Stream* status (currently
**STOPPED**) and a **Start stream** button. Click it.

*(screenshot here — Admin panel Simulator section, Start stream button)*

Within ~10 seconds, the producer publishes its first `sensor-readings`
message. That first publish triggers `JSONSerializer` to register the
JSON schema in Schema Registry under the subject `sensor-readings-value`,
which makes the topic appear as a typed table in Flink's catalog (Part 2
needs this).

Verify with the SR curl from the prereqs:

```bash
curl -u "$CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET" \
    "$CONFLUENT_SCHEMA_REGISTRY_URL/subjects" | jq
# expect: ["sensor-readings-value", ...]
```

Once you see `sensor-readings-value` in the list, leave the simulator
running. The pipeline needs continuous data going forward.

> Don't stop the simulator while running the demo. The Flink ML job in
> Part 2 needs at least 30 windows (~5 minutes of producer runtime) of
> data to warm up its ARIMA model before it can flag anomalies.

## Part 2 — Run the Flink ML SQL

Three SQL files in `flink/` need to land in the Confluent Cloud Flink
workspace, in this order:

| Order | File | What it does |
|---|---|---|
| 1 | `flink/01_sensor_table.sql` | Two `ALTER TABLE` statements that add an `event_time` column (computed from the JSON `timestamp` field) and a 5-second watermark to `sensor-readings`. |
| 2 | `flink/03_alerts_table.sql` | One `CREATE TABLE` statement that creates `equipment-alerts` as a typed table with `'value.format' = 'json-registry'`. |
| 3 | `flink/02_anomaly_detection.sql` | One long-running `INSERT INTO equipment-alerts ...` that windows `sensor-readings`, runs ARIMA, and writes flagged anomalies to the alerts topic. |

> The file numbers are labels, not run order. The actual constraint is:
> producer-runs-first → 01 → 03 → 02. (01 and 03 are independent of each
> other; 02 depends on both.)

### 2.1 Open the Flink workspace

In the Confluent Cloud UI, go to your environment → **Flink** → click
the compute pool you created in Confluent setup → **Open SQL workspace**.

*(screenshot here — Flink compute pool detail with Open SQL workspace button)*

At the top of the workspace, verify the **Catalog** dropdown shows your
environment and the **Database** dropdown shows your Kafka cluster
(`lkc-...`). If either is wrong, change them — Flink can't see the topics
otherwise.

In the left explorer pane, expand the database. You should see
`sensor-readings` listed as a table. If you don't, the simulator hasn't
published yet — go back to Part 1 and confirm the SR subject exists, then
refresh the workspace tab.

> ⚠️ **One statement per Run click.** Confluent Cloud Flink's SQL
> workspace only accepts one statement per submission. Pasting a whole
> multi-statement file at once produces *"Only a single statement is
> supported at a time."* The headers in each `.sql` file repeat this
> warning.

### 2.2 Run `01_sensor_table.sql` (two ALTERs, one at a time)

`01_sensor_table.sql` contains two `ALTER TABLE` statements. Run each
one separately:

1. Open `flink/01_sensor_table.sql` in your editor.
2. Copy **only the first ALTER** (the `ADD event_time AS TO_TIMESTAMP(...)` block):

   ```sql
   ALTER TABLE `sensor-readings`
       ADD (event_time AS TO_TIMESTAMP(`timestamp`));
   ```

3. Paste into the Flink workspace editor → click **Run** → wait for
   *Statement succeeded*.
4. Clear the editor, copy the second ALTER:

   ```sql
   ALTER TABLE `sensor-readings`
       MODIFY WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND;
   ```

5. Paste → **Run** → wait for success.

*(screenshot here — Flink workspace with first ALTER pasted and Run highlighted)*

After both ALTERs succeed, the `sensor-readings` table has a typed
`event_time` column and a 5-second watermark — the time semantics the
streaming job in 2.4 will rely on.

### 2.3 Run `03_alerts_table.sql`

This is a single `CREATE TABLE` statement. Paste the whole file →
**Run**.

> ⚠️ **If you get `failed creating table: table already exists`** —
> Confluent Cloud Flink auto-mirrors every Kafka topic in the cluster as
> a stub table in its catalog. Since you created the `equipment-alerts`
> topic in Confluent setup Part 4.2, that auto-stub already exists, and
> your typed `CREATE TABLE` collides with it. Drop it first, then re-run:
>
> ```sql
> DROP TABLE `equipment-alerts`;
> ```
>
> The topic is empty (no Flink job has produced into it yet), so DROP
> TABLE is non-destructive — Flink either just removes its catalog entry
> or removes the topic too, and the subsequent CREATE recreates both.
> Either way you end up at the right state.

After it succeeds, `equipment-alerts` exists in the catalog as a typed
table with 9 columns, and Schema Registry has a new
`equipment-alerts-value` subject:

```bash
curl -u "$CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET" \
    "$CONFLUENT_SCHEMA_REGISTRY_URL/subjects" | jq
# expect: ["sensor-readings-value", "equipment-alerts-value", ...]
```

### 2.4 Run `02_anomaly_detection.sql` (long-running)

This is the streaming job. Paste the whole file → **Run**. The status
will go to **Running** within a few seconds and **stay there
indefinitely**. Don't stop it.

> 📊 **What this query actually does:** three stacked operations —
> **TUMBLE → ARIMA → filter**.
>
> 1. Chop the live `sensor-readings` stream into 10-second windows per
>    `(machine, sensor)`, take the **average** value per window.
> 2. Fit an **ARIMA(1, 1, 1)** model online per series; it needs 30
>    data points (~5 min of producer runtime) to warm up before flagging
>    anything.
> 3. Filter to rows where the model says "anomaly" **AND** the value is
>    >10% beyond the model's confidence bounds (noise reduction), and
>    INSERT them into `equipment-alerts`.
>
> Caveat: `anomaly_score` is currently the model's `forecast_value` (raw
> sensor units, e.g. ~72°C), not a normalized [0, 1] score. The triage
> agent's severity thresholds (>0.9 = CRITICAL, etc.) therefore always
> hit CRITICAL. The pipeline is functional, but the severity gradient
> is broken — see the comment block in the SQL file for the one-line
> fix.

You can watch the statement's **Records processed** counter in the
workspace UI to confirm it's consuming `sensor-readings` windows. The
counter should climb steadily as the simulator publishes.

*(screenshot here — running statement detail with Records processed climbing)*

> ARIMA needs ~30 windows (~5 min at 10-second tumbles) before it starts
> flagging anomalies, so `equipment-alerts` will stay empty for the
> first few minutes — that's expected.

## Part 3 — Trigger an alert and watch the agent fire

With the simulator running and the Flink streaming job active, you can
now force an anomaly through the pipeline.

### 3.1 Inject an anomaly

Open the dashboard at **`$APP_URL`** (not `/Admin` — the main page).

In the left sidebar, find the **Demo controls** section:

| Control | Value |
|---|---|
| **Machine** | `pump-03` (or any of the 4 machines — pump-03 has the cleanest seed-data narrative) |
| **Sensor** | `vibration` |
| **Intensity** | `~10` (slide it to roughly the middle) |

Click **Inject**.

*(screenshot here — dashboard sidebar with Machine, Sensor, Intensity selected and Inject button)*

The simulator's anomaly injector starts ramping the target reading out
of band over ~60 seconds. After about 30s of ramp, the value crosses
into anomaly territory; on the next 10s tumble window, ARIMA flags it
and Flink writes a row to `equipment-alerts`.

### 3.2 Watch the pipeline

Three places to watch the alert flow:

**Confluent Cloud UI — `equipment-alerts` topic Messages tab:**
Within ~30-60s of the inject, you should see a JSON message land. It
looks like:

```json
{
  "machine_id": "pump-03",
  "sensor_type": "vibration",
  "value": 7.84,
  "unit": "mm/s",
  "anomaly_score": 7.21,
  "is_anomaly": true,
  "event_time": "2026-05-05T...",
  "facility": "plant-south",
  "detected_at": "2026-05-05T..."
}
```

**Code Engine bridge logs:**

```bash
ibmcloud ce app logs --name bridge -f
```

Within ~3 seconds of the row landing in `equipment-alerts`, the bridge
prints something like:

```
[14:32:11] alert pump-03 vibration → j.chen@acme-plant.com
<the agent's full response, including reasoning + email body>
```

**Dashboard — *Agent activity* panel** on the right side of `$APP_URL`:
Within ~10-30s of the bridge invocation, two rows appear:
- `{"type": "alert", ...}` — the raw alert payload
- `{"type": "response", ...}` — the triage agent's full reasoning,
  including which manual section it cited, the dominant historical fix,
  and the email body it composed

*(screenshot here — dashboard with Agent activity panel showing both rows)*

### 3.3 Verify the email landed (optional)

If you attached the email tool to the triage agent in
orchestrate-setup.md Part 4.3, the agent will have sent an email to the
technician on file for the affected machine. The four hardcoded
mappings (from the seed):

| Machine | Technician |
|---|---|
| compressor-01 / compressor-02 | `m.torres@acme-plant.com` |
| pump-03 | `j.chen@acme-plant.com` |
| turbine-04 | `r.patel@acme-plant.com` |

For a demo run with a fake email address, the email tool will report a
delivery failure — that's expected. The triage logic still completed;
the email path just had no real inbox to land in.

## Demo complete

🎉 If you got here with both the alert row and the agent activity
visible, the full pipeline is alive end-to-end:

```
Inject → simulator (ramp) → sensor-readings (Kafka) →
  Flink TUMBLE + ARIMA → equipment-alerts (Kafka) →
    bridge consumer → Orchestrate triage agent → 
      (history lookup + manual KB + dominant-fix decision + email) →
        agent_activity log → dashboard
```

What's running right now:

| Component | Where | What it's doing |
|---|---|---|
| `simulator` (CE) | Code Engine, public HTTPS | Producing 12 readings every 10s to `sensor-readings` |
| `sensor-readings` topic | Confluent Kafka | Receiving the simulator's stream |
| Flink statement #02 | Your Flink compute pool | TUMBLE + ARIMA, writing anomalies to `equipment-alerts` |
| `equipment-alerts` topic | Confluent Kafka | Holding flagged anomalies |
| `bridge` (CE) | Code Engine, public HTTPS | Consuming `equipment-alerts`, calling triage agent, logging activity |
| `maintenance_triage_agent` | watsonx Orchestrate | Running its 12-step workflow per alert |
| `investigator-api` (CE) | Code Engine, public HTTPS | Serving `/agent_activity` GETs/POSTs and `/recent_anomalies` Kafka tails |
| `app` (CE) | Code Engine, public HTTPS | Streamlit dashboard at `$APP_URL` |

## What to try next

- **Inject other machines + sensors.** Each `(machine, sensor)` pair has
  its own dominant fix in the seed data — see the seed in
  `setup/db/02_seed.sql` for the exact patterns. The triage agent's
  output should reference different manual sections and historical
  resolutions per pair.
- **Ask the investigator chat** (the chat widget at the bottom-right of
  `$APP_URL`) free-form questions about the maintenance database, e.g.:
  - *"How many vibration anomalies on pump-03 in the last hour?"*
  - *"What's the most common root cause for compressor temperature alerts?"*
  - *"Which parts are backordered?"*
- **Stop the stream temporarily** (admin panel **Stop stream**) to
  freeze the dashboard without losing setup. Click **Start stream**
  later to resume.

## If something breaks

The most useful diagnostic commands are collected in
[Troubleshooting](./trouble-shooting.md). Common cases:

- **No row in `equipment-alerts` after 6+ minutes** — Flink statement
  #2 may have errored. Check its status in the workspace; click into it
  to see the error message.
- **Row in `equipment-alerts` but bridge log silent** —
  `ibmcloud ce app logs --name bridge | tail -30` to see the most
  recent entry. The bridge container may be paused or the consumer
  group rebalancing.
- **Bridge log shows runs but the dashboard's *Agent activity* panel
  is empty** — investigator-api `/agent_activity` route or DB
  connection issue. `ibmcloud ce app logs --name investigator-api | tail -30`.
- **The simulator container's producer fails with
  `Failed to resolve 'pkc-...'`** or `Schema registry error: 401`/`403`
  — `.env` had bad `CONFLUENT_*` values when you ran
  `code-engine-deploy.sh`. Re-check the values, then re-run the deploy
  to refresh `pm-app-secrets`.

For all the diagnostic curl forms (SR subjects check, recent anomalies,
direct Kafka topic consumes), Code Engine commands (logs, scale, etc.),
and the common-errors table, see [Troubleshooting](./trouble-shooting.md).

> **To pause for cost** (e.g., overnight): scale all 4 CE apps to zero
> and stop the Flink statement. Specific commands are in TROUBLESHOOTING.md
> under "Code Engine apps" and the Flink section. Confluent costs are
> minimal when idle; the only meaningful spinning meter is the Flink
> streaming statement.
