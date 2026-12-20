# From Sensor Noise to Technician Inbox: Architecture of an Agentic Predictive-Maintenance Pipeline

*Confluent Cloud, Apache Flink SQL, and IBM watsonx Orchestrate working as one closed loop. Part 1 of 2: how it works and why it is built this way. [Part 2](./02-hands-on-setup-guide.md) is the hands-on build, including every problem we hit.*

---

## TL;DR

We built a pipeline that goes from a raw sensor reading to an email in a technician's inbox with no human in the middle:

1. Simulated plant sensors publish readings to a **Kafka topic** on Confluent Cloud, validated by **Schema Registry**.
2. A single, always-running **Flink SQL statement** averages readings into 10-second windows and runs **ARIMA anomaly detection** inside the stream.
3. Genuine outliers are written to a second topic, `equipment-alerts`.
4. A small bridge process hands each alert to an **AI agent in watsonx Orchestrate**.
5. The agent calls tools to pull maintenance history, parts stock, similar past incidents, the live 10-second window and recent anomalies. It then reads the matching section of the equipment manual (RAG) and picks a recommended fix.
6. It **emails the technician** a structured triage report.

This post explains each layer, the design decisions behind it, what we measured, and where the design is fragile. Nothing here is theoretical: every number and behavior below comes from the repository code or from our own runs, and we flag the places where we did not verify something.

---

## 1. The problem: an alarm is not a diagnosis

Heavy rotating equipment such as compressors, pumps and turbines tends to fail gradually. Temperature creeps, vibration steps up, pressure drifts. Most plants watch these signals with static thresholds ("alarm if temperature > 80 °C"). That approach has three well-known weaknesses:

- **Thresholds ignore context.** A reading that is normal at full load can be abnormal at idle. A fixed line is either too tight (alert fatigue) or too loose (late warnings).
- **Batch analytics arrive late.** If readings land in a historian or data lake and are scored on a schedule, the anomaly is found after the fact.
- **An alert carries no next step.** The technician who receives "compressor-01 temperature high" still has to find the maintenance history, check whether the part is in stock, remember what fixed it last time, and look up the right section of a long manual.

The third point is where most of the time goes, and it is the one a streaming pipeline alone does not fix. That is why this design adds an agent *after* the stream: the stream answers "is something wrong, right now?", and the agent answers "so what should we do about it?".

---

## 2. System overview

![System overview: sensors, Confluent Cloud, Flink, bridge, Orchestrate agent and backend](./images/01-system-overview.png)

There are four layers:

| Layer | What it does | Where it runs |
|---|---|---|
| **Streaming** | Ingest, govern, and window the sensor data | Confluent Cloud (Kafka, Schema Registry, Flink) |
| **Detection** | Score each window against a forecast, emit outliers | Flink SQL, inside the stream |
| **Orchestration** | Turn an alert into a decision and an email | watsonx Orchestrate (agent, knowledge base, tools) |
| **Backend** | Serve history, parts and Kafka lookups to the tools | Investigator API + Postgres (Docker locally or Code Engine) |

---

## 3. The data: what the sensors send

The simulator models four machines across two plants, each with three sensors:

| Machine | Facility | Criticality |
|---|---|---|
| `compressor-01` | plant-north | high |
| `compressor-02` | plant-north | medium |
| `pump-03` | plant-south | high |
| `turbine-04` | plant-south | critical |

| Sensor | Baseline mean | Std deviation | Unit |
|---|---|---|---|
| temperature | 72.0 | 2.0 | celsius |
| vibration | 3.5 | 0.5 | mm/s |
| pressure | 150.0 | 5.0 | psi |

Every two seconds the producer emits one reading per machine per sensor, so there are 12 series and roughly five readings per series inside each 10-second window. Values are Gaussian noise around the mean plus a slowly wandering drift term, so the signal looks alive rather than flat.

Each message is JSON, serialized with the Confluent JSON Schema serializer and keyed by `machine_id`:

```json
{
  "machine_id": "compressor-01",
  "sensor_type": "temperature",
  "value": 71.3,
  "unit": "celsius",
  "timestamp": "2026-12-18 15:48:42.958",
  "facility": "plant-north"
}
```

### Injecting a fault

A demo needs anomalies on demand. The control API lets you pick a machine, a sensor and an **intensity**. While an injection is active, the producer adds an offset to that one series:

```
offset = ramp x intensity x std
```

- `ramp` climbs linearly from 0 to 1 over 20 seconds, holds, then ramps back down.
- At intensity 5, temperature (std 2.0) peaks about **+10 °C**, vibration (std 0.5) about **+2.5 mm/s**, and pressure (std 5.0) about **+25 psi**.
- Injections clear themselves after the ramp, the hold, and a randomized 15-25 second ramp-down. The hold is `max(20, 40 / intensity)` seconds, so higher intensities clear sooner.

The lifecycle of one injection, as the producer implements it:

![Lifecycle of an injected fault: ramp up, hold, ramp down, cleared](./images/02-injection-lifecycle.png)

Offset applied to the one series at each moment: ramp x intensity x std, where ramp goes 0 to 1, stays at 1, then returns to 0.


A gradual ramp is deliberate. A one-sample spike would be averaged away by the 10-second window. A ramp resembles real degradation and gives the forecaster something to diverge from.

---

## 4. Layer 1: Kafka, Schema Registry, and event time

### Why a governed topic

Sensor firmware changes. If a producer starts sending `temp` instead of `temperature`, you want the write to fail at the edge, not corrupt a stream job three hops later. Registering a JSON Schema for `sensor-readings` gives you that contract. In Confluent Cloud, **Stream Governance (Essentials)** must be enabled for Schema Registry to exist, and Flink's `json-registry` format reads its column types from it.

### A quirk worth knowing

Flink derives its table schema from Schema Registry. The schema is registered the first time the producer writes a message. If you try to configure Flink before any data has been produced, the table looks like two raw `BYTES` columns, and your SQL fails with `Column 'machine_id' not found in any table`. The lab's own SQL file calls this out: **publish at least one message first, then `DESCRIBE` the table and confirm you see typed columns.**

### Event time and watermarks

Two small statements make the rest of the pipeline correct:

```sql
ALTER TABLE `sensor-readings` ADD event_time AS `$rowtime`;

ALTER TABLE `sensor-readings`
  MODIFY WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND;
```

- `$rowtime` is the Kafka record timestamp, exposed as a time attribute named `event_time`.
- The watermark says "I will tolerate events up to 2 seconds late." Flink closes a window only after the watermark passes its end. That trades a small, bounded delay for window results that do not depend on arrival order.

---

## 5. Layer 2: detection inside the stream

The detection layer is one long-running `INSERT INTO ... SELECT`. It has three stages.

![The three Flink SQL stages from sensor-readings to equipment-alerts](./images/03-flink-stages.png)

### Stage 1: tumbling windows

```sql
WITH windowed_sensors AS (
    SELECT machine_id, sensor_type, unit, facility, window_time,
           AVG(`value`) AS avg_value
    FROM TABLE(
        TUMBLE(TABLE `sensor-readings`, DESCRIPTOR(event_time), INTERVAL '10' SECONDS)
    )
    GROUP BY machine_id, sensor_type, unit, facility,
             window_start, window_end, window_time
)
```

Ten seconds of data averaged into one number smooths sensor noise while staying responsive. It also means the detector sees about one point per 10 seconds per series, which is what the forecaster is trained on.

### Stage 2: ARIMA per series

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

Three things matter here:

- **`PARTITION BY machine_id, sensor_type`** gives each of the 12 series its own model. A compressor's temperature baseline has nothing to do with a turbine's vibration baseline, so they must not share state.
- **`minTrainingSize = 15`** means the model needs 15 windows before it will flag anything: 15 x 10 s = **2.5 minutes of warm-up**. Inject a fault earlier and nothing happens, which looks like a bug but is not. The lab's own SQL file documents this.
- The function returns a struct. The query uses its `is_anomaly`, `forecast_value`, `upper_bound` and `lower_bound` fields.

### Stage 3: score and filter

```sql
LEAST(1.0,
      ABS(avg_value - anomaly.forecast_value) /
      NULLIF(anomaly.upper_bound - anomaly.lower_bound, 0)) AS anomaly_score
...
WHERE anomaly.is_anomaly = TRUE
  AND ABS(avg_value - anomaly.forecast_value)
        / NULLIF(anomaly.upper_bound - anomaly.lower_bound, 0) > 0.95
```

The score is the deviation from the forecast divided by the width of the confidence band, capped at 1.0. `NULLIF(..., 0)` guards against a zero-width band. The extra `> 0.95` filter means two conditions must hold: the model must call it an anomaly *and* the deviation must be nearly a full band-width. That second check is the sensitivity dial.

The path from one window to one alert has three gates, in this order:

![The three gates between a window average and an alert](./images/04-alert-gates.png)


| Knob | Where | Effect |
|---|---|---|
| `minTrainingSize` | `JSON_OBJECT(...)` | Longer warm-up, steadier baseline |
| `> 0.95` | `WHERE` clause | Higher means fewer, more severe alerts |
| `INTERVAL '10' SECONDS` | `TUMBLE` | Longer smooths more but reacts later |
| `INTERVAL '2' SECOND` | watermark | More tolerance for late data, more delay |

### What an alert looks like

```json
{
  "machine_id": "compressor-02",
  "sensor_type": "temperature",
  "value": 79.39,
  "unit": "celsius",
  "anomaly_score": 1.0,
  "is_anomaly": true,
  "event_time": 1797627439999,
  "facility": "plant-north",
  "detected_at": 1797627444020
}
```

`detected_at` is the processing time when Flink emitted the alert, so `detected_at - event_time` is a direct measure of detection delay. In the two alerts we inspected it was about **4.0 and 4.2 seconds**. That is the 10-second window closing plus the 2-second watermark, measured from the window's timestamp.

> The `equipment-alerts` topic should be created by Flink's `CREATE TABLE`, not by hand. That way the `TIMESTAMP` columns are registered correctly in Schema Registry. The repository's SQL file says the same.

---

## 6. Layer 3: the bridge

Something has to carry an alert from Kafka to the agent. The repository does it with a short Python process, `alert_consumer.py`:

1. Subscribes to `equipment-alerts` (consumer group `orchestrate-bridge`, offset reset `latest`, so it only reacts to new alerts).
2. Strips the 5-byte Schema Registry wire header and parses the JSON.
3. **Deduplicates**: one alert per `(machine, sensor)` per 90 seconds. A single injection produces several consecutive anomalous windows, and without this the technician would get several emails for one event.
4. **Looks up the technician** through the Investigator API's `/technician_for` endpoint and adds `technician_email` to the payload.
5. Records the alert to the activity feed, then calls the agent through the Orchestrate REST API (`/v1/orchestrate/{agent_id}/chat/completions`), authenticating with an IAM token derived from the API key.
6. Records the agent's reply in the activity feed so the dashboard can show it.

![Bridge flow: dedup, technician lookup, agent call](./images/05-bridge-flow.png)


Notice what the bridge does *not* do: it holds no business logic about maintenance. It adds one fact (who to email) and forwards the alert. All reasoning lives in the agent.

---

## 7. Layer 4: the agent

### Tools

The Maintenance Agent has these tools:

| Tool | Purpose |
|---|---|
| `maintenance_history_lookup` | One dispatcher with five operations: `maintenance_history_for`, `recent_incidents`, `similar_incidents`, `dominant_fix_for`, `parts_inventory` |
| `kafka_stream_window` | Min / max / avg / last of a sensor over the last N seconds, read from the live topic |
| `kafka_threshold_crossed` | When a sensor first crossed a threshold in a lookback window |
| `recent_anomalies` | Flink-detected anomalies from the last N hours, read from `equipment-alerts` |
| `send_email_with_gmail` | Sends the report (the tool's catalog name; internal name `send_an_email_...`) |
| `maintenance_manual` (knowledge base) | RAG over the equipment runbook, REM-MAN-24 Rev 2.4 |

`dominant_fix_for` is the interesting one. It looks at resolved incidents of the same machine type and sensor within a window and returns the most frequent root cause as `occurrences / total_resolved`. In our data that came back as, for example, **2 of 4** similar compressor temperature incidents resolved by an oil change and filter replacement, per manual section 3.1.1, Option A.

### A deliberately boring workflow

The agent's instructions are a numbered procedure, not a free-form prompt:

1. Extract the fields from the alert.
2-5. Four history lookups (maintenance history, parts inventory, similar incidents, dominant fix).
6. Pull the live 10-second window.
7. Pull the last 24 hours of anomalies and *synthesize* them against the maintenance history ("did a recent repair precede this?").
8. Retrieve the matching "Possible solutions" block from the manual.
9. Compute severity from the score: **> 0.9 CRITICAL, > 0.7 HIGH, > 0.5 MEDIUM, otherwise LOW**.
10. Choose the recommended option (see below).
11. Send the email.
12. Print a fixed-format summary and stop.

![Maintenance Agent workflow, steps 1 to 12](./images/06-agent-workflow.png)

Fixed steps make the agent predictable, testable, and easy to compare run to run. The instructions also say "Never ask questions", because this agent runs unattended: nobody is there to answer.

### The decision principle

The manual lists several options (A, B, C) for each symptom. The history tells you which option has actually *worked* on this kind of machine. So the rule is:

- Parse the section and option letter out of the dominant fix's root-cause text.
- If that option appears in the retrieved manual block, recommend it as the "historical winner".
- If it does not, recommend Option A and add a one-sentence discrepancy note rather than silently picking.
- If there is no history at all, recommend Option A and say so.

![How the recommended manual option is chosen](./images/07-option-decision.png)

This keeps the recommendation grounded in two independent sources (what the manual allows and what history supports) and makes disagreement visible instead of hidden.

### What the email contains

Here is the structure the agent sends, shown with representative content:

```text
Subject: [CRITICAL] compressor-01 - maintenance triage

Anomaly Detected
- Sensor: temperature
- Value: 85.3 celsius
- Anomaly Score: 0.97
- Severity: CRITICAL
- Live window (last 10 s): min 69.1 / max 75.1 / avg 71.8 celsius

Maintenance History
- 2026-11-18: Routine inspection - all parameters within spec (preventive)
- 2026-06-21: Bearing replacement - excessive vibration detected (corrective)

Parts Status
- Bearing kit (BK-4420): 3 in stock
- Filter set (FS-2200): 12 in stock
- Motor assembly (MA-7100): 1 in stock

Prior Patterns
- Discharge temperature above curve at steady flow - resolved by BK-4420
  bearing replacement per section 3.1.1 Option B

Investigator Findings
- <agent's synthesis of the last 24 h of anomalies and recent maintenance>

Recommended Action
Manual section 3.1.1 lists Options A-C. Prior pattern: 2 of 4 similar resolved
incidents in the last 180 days were fixed via "oil change and FS-2200 filter
replacement per section 3.1.1 Option A". Recommend Option A first.
Expected duration 2-4 hours, parts: FS-2200 (in stock).
If no improvement within 4 hours, escalate to Option B (bearing replacement).
```

---

## 8. The second agent: an investigator you can talk to

Alerts are push. Operators also need pull: "What has vibration been on turbine-04 for the last 10 seconds?" or "When was compressor-02 last serviced?"

A second agent, the **Investigator Agent**, answers those. It uses `list_tables`, `describe_table` and `run_read_only_query` for ad-hoc lookups, plus the Kafka and anomaly tools for live data. Its instructions are strict in two ways:

- **Output rules**: answer in plain language only. Never show SQL, column names, raw JSON or tool output to the user.
- **Writes are forbidden**: it must refuse anything that is not a read.

The read-only guarantee is enforced twice: by the agent's instructions *and* by the backend API (below), because a prompt is a request, not a security boundary.

---

## 9. The backend: Investigator API, Postgres, and the MCP server

The tools do not talk to databases directly. They call a small **Investigator API** (FastAPI) that sits in front of Postgres and Kafka:

| Endpoint | Purpose |
|---|---|
| `GET /healthz` | Liveness |
| `GET /list_tables`, `GET /describe_table`, `POST /query` | Read-only schema exploration and ad-hoc SELECTs |
| `GET /maintenance_history_for`, `/recent_incidents`, `/similar_incidents`, `/dominant_fix_for` | History queries |
| `GET /recent_anomalies` | Tails `equipment-alerts` |
| `GET /stream_window`, `GET /threshold_crossed` | Tails `sensor-readings` |
| `GET /technician_for` | Who to email for a machine |
| `GET/POST/DELETE /agent_activity` | The activity feed the dashboard shows |

How the pieces connect, and where the two data sources sit:

![Backend connectivity: Orchestrate tools, ngrok, nginx, API, Postgres, Kafka](./images/08-backend-connectivity.png)

Solid arrows go through the API. The dotted arrow to the MCP server is the optional route we did not connect to Orchestrate. The dotted arrow to the snapshot is the trap described next: `maintenance_history_lookup` reads a file bundled with the tool and never touches the API or Postgres.


The repository also ships an **MCP server** that exposes the same capabilities over Server-Sent Events. In our run we used the simpler route, where the Orchestrate CLI imports plain Python tools that call the API over HTTP. The MCP server started and answered on `/sse` in our tests, but we did not connect Orchestrate to it, so we make no claims about that path.

### Two data sources, one subtle trap

There are two copies of the history data:

- The **API** reads live **Postgres**.
- The `maintenance_history_lookup` tool reads a **SQLite snapshot bundled inside the tool package**.

The bundled snapshot needs no network call, which is convenient. But it is *frozen at build time*. The seed data uses dates relative to "today", so a snapshot built months ago ages out of the 180-day lookback window and the agent starts reporting "no prior incidents". We hit exactly this. The fix is to rebuild the snapshot from the seed and re-import the tool, as [Part 2](./02-hands-on-setup-guide.md) shows. If you adapt this design, prefer one live source of truth.

---

## 10. End-to-end timeline

![End-to-end sequence from sensor reading to technician email](./images/09-end-to-end-sequence.png)

### What we measured

| Step | Observation |
|---|---|
| Window close to alert emitted | About 4 seconds (`detected_at` minus `event_time`, two alerts) |
| Alert logged to agent reply | Roughly 25-55 seconds (three alerts in the activity log) |
| Warm-up before any alert is possible | 2.5 minutes (15 windows x 10 s) |
| Dedup cooldown | 90 seconds per (machine, sensor) |

Almost all of the elapsed time after detection is the agent making about nine tool calls and an LLM generation. Detection itself is fast. If you need faster dispatch, that is where to look.

---

## 11. What can go wrong, and what we learned

These came from real failures during the build.

**1. An agent can describe an action it never took.**
Early on, the agent printed `Technician: emailed at <address>` and even drafted an "Email Sent" block, but no email arrived. The Gmail tool was never called. The model had followed steps 1-10, then written the summary as if step 11 had happened. Two changes fixed it: naming the tool explicitly in the instructions with its real argument names, and making the summary line report the tool's actual result (`emailed at ...`, `email FAILED: <error>`, or `no recipient on file`). We then verified from the run's step history that `send_email_with_gmail` was called and returned `is_success: true`. **Lesson: never trust an agent's claim of an action. Check the tool-call log.**

**2. Importing from source can silently undo UI changes.**
We added the Gmail tool in the Orchestrate UI. A later re-import of the agent from its YAML replaced the tool list with the four tools the file declared, removing Gmail. If you manage agents as code, put every tool in the YAML.

**3. Credentials have environments.**
The Gmail connection had separate **draft** and **live** credential states. The builder's chat uses draft; the error "Authentication failed using the team credentials" was a draft connection with no credentials entered, while live looked fine.

**4. Snapshots drift.** See section 9.

**5. Unattended agents need idempotence.** Without the 90-second dedup, one injected fault would email repeatedly.

---

## 12. Production hardening checklist

This is a bootcamp lab, not a production system. Before anything like it goes near a real plant:

- **Authenticate the backend.** The Investigator API has no authentication, including its ad-hoc `/query` and its `DELETE /agent_activity`. Anyone who can reach it can use it. Put it behind real auth or private networking.
- **Enforce read-only in the database**, with a read-only role, not only in application code and prompts.
- **Do not expose your laptop.** A tunnel is fine for a demo and a poor idea for anything else.
- **Remove secrets from source.** The optional Maximo tools in the repository contain a hardcoded API key and host. Treat any key committed to a repository as compromised and rotate it. Use platform connections or secret stores.
- **Rotate any credential that has appeared in chat, logs or screenshots.**
- **Keep a human in the loop for consequential actions.** An email is low risk. Creating or closing work orders, or changing equipment setpoints, deserves approval.
- **Alert on the pipeline itself.** If the Flink statement stops, you get silence, which looks the same as "all healthy". Monitor statement status and lag.
- **Evaluate the model choice.** We used `groq/openai/gpt-oss-120b`. It followed the procedure but skipped the email step until we made it explicit. Test your chosen model on your own procedure.

---

## 13. Optional extension: work orders in IBM Maximo

The repository includes a further lab: an HTTP sink connector sends alerts to Node-RED, which calls a **Maximo Agent** to create a work order and later update it with the agent's analysis, so the ticket carries the diagnosis. It needs a Maximo instance, a public Node-RED URL and a sink connector. We did not build this part, so we do not describe its behavior beyond the repository's own README.

---

## Takeaways

- **Put detection where the data is.** Windowing and ARIMA inside Flink removes a service hop and a batch delay. In our runs the alert was emitted about 4 seconds after the window it described.
- **Separate "something is wrong" from "what to do".** The stream decides the first; an agent with tools and a manual decides the second.
- **Constrain the agent.** A numbered procedure, explicit tool names and a decision rule beat a clever prompt.
- **Verify actions, not words.** Read the tool-call log.
- **Mind your data's age.** Anything bundled, cached or snapshotted will eventually disagree with the live system.

Ready to build it? Continue with **[Part 2: the hands-on setup guide](./02-hands-on-setup-guide.md)**.

<!-- AUTHOR TODO: add your repository URL, the architecture diagram image if you prefer an image over Mermaid, and a screenshot of the dashboard and the received email. -->
