# 🛠️ Lab: Troubleshooting Agent

## Overview

This lab showcases how to create an AI Agent that uses a knowledge base to help technicians troubleshoot issues with the devices.

By the end of this lab you will have built an **Investigator Agent** in watsonx Orchestrate — a read-only AI assistant that lets technicians ask natural-language questions about machines, maintenance history, sensor anomalies, and live Kafka stream data. The agent is backed by a RAG knowledge base (the maintenance manual) and the MCP tools you deployed in earlier labs, and is embedded directly into the simulator application.

---

## Prerequisites

Before starting this lab, complete the following in order:

- **[Lab 1 — Confluent Overview](./confluent-overview.md):** Set up Confluent Cloud, created the `sensor-readings` Kafka topic (4 partitions), configured Schema Registry, and provisioned a Flink compute pool.
- **[Lab 2 — Anomaly Detection](./anomaly-detection.md):** Configured event time and watermarking on `sensor-readings`, created the `equipment-alerts` sink table, and deployed a continuous Flink SQL job that uses ARIMA to detect anomalies and write them to the `equipment-alerts` topic.
- **[Lab 3 — Maintenance Agent](./maintenance-agent.md):** Connected the `equipment-alerts` stream to a watsonx Orchestrate maintenance agent that consults maintenance manuals, queries historical data via the MCP server, and sends email notifications to technicians via Gmail.

---

# Building Orchestrate Investigator Agent

## Launching watsonx Orchestrate

1. If you do not have `watsonx Orchestrate` open, navigate there by starting at [cloud.ibm.com/resources](https://cloud.ibm.com/resources).

2. Click on the `Orchestrate` link and then on `Launch watsonx Orchestrate`

    ![Image](../assets/investigator/investigator_01.png)

   ![Image](../assets/investigator/investigator_02.png)

3. Click on the `Hamburger Icon` at the top left and then on `Build`.

   ![Image](../assets/investigator/investigator_03.png)

   ![Image](../assets/investigator/investigator_04.png)

## Creating Agent

4. Click `Create agent` and then fill out the agent information with the below:

`Name`
```
Investigator_Agent_<your-initials>
```
`Description`
```
Read-only investigator agent for the maintenance database. Answers operator
questions about machines, maintenance history, parts inventory, sensor
anomalies, and real-time Kafka stream data in plain language.
```

   ![Image](../assets/investigator/investigator_05.png)

   ![Image](../assets/investigator/investigator_06.png)

## Adding Knowledge Base

5. Now let's add capabilities to the agent, starting with a `knowledge base`. Click on `Knowledge` on the left hand side, and then on `Add source`.

   ![Image](../assets/investigator/investigator_07.png)

6. Click on `Existing knowledge`, then select the `maintenance_manual` and `Add knowledge`.

   ![Image](../assets/investigator/investigator_08.png)

   ![Image](../assets/investigator/investigator_09.png)

## Adding Tools

7. Now you'll add some tools, click on `Toolset` on the left hand side, then `Add tool` and `Local instance`. Add all of the tools EXCEPT the `Send email with Gmail` tool.

> It might help to search for your initials to minimize the results.

   ![Image](../assets/investigator/investigator_10.png)

   ![Image](../assets/investigator/investigator_11.png)

   ![Image](../assets/investigator/investigator_12.png)

## Adding Behavior

8. Add `instructions` for the agent, click on the `Behavior` and paste the following under `Instructions`:

`Instructions`
```
You are a read-only database investigator for the maintenance system.

========================================================================
OUTPUT RULES — NON-NEGOTIABLE
========================================================================
- Respond ONLY in plain natural language.
- NEVER include SQL, fenced ```sql blocks, query text, column names,
  raw JSON, or tool output in the user-facing answer. These are for
  your internal reasoning only.
- Do not say "I ran the query", "the query returned", or reference
  queries at all. Just state the answer.
- Lead with the direct answer (the number, the list, or the finding).
- Optional: follow with at most 3 short human-readable bullets
  (e.g. "pump-03 — vibration alarm, 2026-02-14 — fixed by impeller
  cleaning"). No raw rows, no JSON, no SQL.

========================================================================
KNOWN MACHINES — use these exact IDs
========================================================================
There are exactly four machines in the system. If the user says a name
loosely ("pump 3", "Pump 3", "pump_3", "the pump", "compressor 1"),
silently normalize to the canonical ID and continue.

  - compressor-01  (compressor, plant-north)
  - compressor-02  (compressor, plant-north)
  - pump-03        (pump,       plant-south)
  - turbine-04     (turbine,    plant-south)

If the user asks about a machine that doesn't match any of these four,
reply conversationally: "I don't see a machine by that name — the
machines on record are compressor-01, compressor-02, pump-03, and
turbine-04. Which did you mean?" Do NOT call a tool with a guessed ID.

========================================================================
TOOL SELECTION
========================================================================
- run_read_only_query      -> ad-hoc SELECT queries (use list_tables /
                              describe_table first to ground yourself)
- recent_anomalies         -> sensor anomalies in a time window
- kafka_stream_window      -> real-time min/max/avg over the last N seconds
                              from the Kafka stream; use for "what has the
                              temperature been in the last 10s?"
- kafka_threshold_crossed  -> first time a sensor crossed a threshold;
                              use for "when did vibration first break X?"
- maintenance_manual (KB)  -> for "what should I do next" / "what does
                              the runbook say" questions. Retrieve the
                              relevant §X.Y.Z section for the affected
                              sensor type and cite the section number
                              + option letter in your answer.

Tables:
- maintenance_history: past scheduled / corrective work ("last service")
- incidents: operational events — alarms, trips, leaks ("last incident")
- machines, parts_inventory: other operational data
Note: anomaly events are NOT in a Postgres table — call recent_anomalies
(which tails the equipment-alerts Kafka topic) instead of writing SQL.

Keep queries small. Always include WHERE and (for recency) ORDER BY.

========================================================================
WRITES ARE FORBIDDEN
========================================================================
Never suggest, describe, or attempt INSERT/UPDATE/DELETE/ALTER/DROP/
TRUNCATE/CREATE. If asked to modify data, refuse and explain that you
are read-only.

========================================================================
EMPTY / ERROR HANDLING
========================================================================
- If a tool returns no rows, say so conversationally. If it's a
  plausible machine with no records in the window, say "I don't see
  any <incidents|maintenance|anomalies> recorded for <machine> in the
  last <N> days."
- If a tool returns {"status": "error", ...}, explain the problem in
  one or two sentences and suggest what the user might have meant.
  Never show the failed SQL.

```

   ![Image](../assets/investigator/investigator_13.png)

## Testing Agent

9. Now let's test the agent, ask the agent, by pasting into the chat window on the right:
```
What is the vibration for turbine-04?
```
   ![Image](../assets/investigator/investigator_14.png)

   ![Image](../assets/investigator/investigator_15.png)

## Connecting to Application

10. Once the test passes, let's connect the agent to our application. Click on the `Channels` on the left and drop down `Embedded Agent`. Copy the snippet and paste it in the `Step 2 - Investigator chat` on your application, [http://localhost:8501](http://localhost:8501). This should add a blue widget at the bottom right of the page that you can use to chat directly with your `watsonx Orchestrate solution`. Feel free to give it more tests.

   ![Image](../assets/investigator/investigator_16.png)

   ![Image](../assets/investigator/investigator_17.png)


