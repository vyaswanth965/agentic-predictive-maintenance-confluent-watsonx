# ⚙️ Real-time Intelligent Predictive Maintenance with AI Agents

`Industry`
`Confluent` 
`RAG`
`Multi-agent orchestration`
`No code`

<img width="1619" alt="banner-maintenance" src="./assets/banner-maintenance.png" />


## 🤔 The Problem

ABC Industries wants to automatically address potential malfunctions in their machinery, including pumps, turbines, and compressors.
These have multiple associated sensors for variables such as temperature, pressure, and humidity.

Malfunctions often get misdiagnosed resulting in potential machine faliures, causing ABC Industries to lose millions of dollars in production costs. 

<img width="1392" alt="machine-failure" src="./assets/machine-failure.png" />


## 🎯 Objective

ABC Industries plans to implement an AI-powered Real-time System to automate the management of machinery malfunctions by:

* Detect anomalies in real time using Confluent
* Notify the operators and provide them with a real-time report so they can quickly deliver maintenance or repairs
* Provide the operators with an interactive agentic tool that answers questions and retrieves real-time data related to affected machines, along with potential solutions that have been successful in the past.

## 📈 Business Value

* Reduction in machinery downtime and potential failures resulting in both time and money savings.
* Saving operators time and worry when detecting, diagnosing, and troubleshooting issues.
* Improving the overal quality and throughput of the products delivered by ABC industries.
  
## 🏛 Architecture


```
┌─────────────┐     ┌──────────────┐    ┌────────────┐    ┌──────────────┐    ┌─────────────────┐
│  Simulator  │────▶│   Confluent  │───▶│   Flink    │───▶│ Orchestrate  │<───│ Postgres + RAG  │
│             │     │    Cloud     │    │    (ML)    │    │   Agents     │    │     (history)   │
└─────────────┘     └──────────────┘    └────────────┘    └──────────────┘    └─────────────────┘
                            │                 │                    │
                            │                 │                    │
                            ▼                 ▼                    ▼
                    ┌──────────────┐   ┌─────────────┐      ┌──────────────┐
                    │  Dashboard   │   │   Bridge    │      │    Email     │
                    │  (Streamlit) │   │  Consumer   │      │ Technician   │
                    └──────────────┘   └─────────────┘      └──────────────┘
```


## 📝 Step-by-step Hands-on Lab

Go through the following labs to learn how to build an AI-powered Real-time System to automate equipment maintenance:

### ⚡ [Lab 1: Real-time data overview](lab/confluent-overview.md)
An overview of real-time data capabilities in Confluent. How to create topics/variables, connect data sources, etc. Maybe add performance/governance later.

### 🤖 [Lab 2: Agentic Anomaly detection](lab/anomaly-detection.md)
Here you will learn how to detect anomalies in real time using Apache Flink. 

### 💯 [Lab 3: Maintenance Agent](lab/maintenance-agent.md)
In this lab, you will learn how to create AI Agent capable of summarizing the data related to the anomaly, and send an email with a report to the technician to review.


### 💯 [Lab 4: Automating Order Generation with Maximo (optional)](lab/Maximo_AI_agent/README.md)
In this lab, you will learn how to leverage the prebuilt Confluent connector and integrate HTTP sink and source connectors to process equipment alerts, create work orders, and update Maximo using an Investigation Agent and AI-powered visual analysis during inspections.

### 🆘 [Lab 5: Agentic Issue Resolution](lab/agentic-troubleshooting.md)
This lab showcases how to build an AI Agent that allows for querying additional data for diagnostics, and also suggests potential solutions.

<!--
## 🎬 Demo

Step-by-step UI walkthrough that gets the demo running end-to-end.
Follow these in order:

1. [lab/ibm-cloud-setup.md](./lab/ibm-cloud-setup.md) — IBM Cloud SSH key, API key, watsonx Orchestrate instance
2. [lab/confluent-setup.md](./lab/confluent-setup.md) — Confluent environment, Kafka cluster, Schema Registry, topics, Flink compute pool
3. [lab/orchestrate-setup.md](./lab/orchestrate-setup.md) — Orchestrate agents, tools, knowledge base, plus the Code Engine deploy
4. [lab/RUN-DEMO.md](./lab/RUN-DEMO.md) — start the simulator, run the Flink ML SQL, trigger the first inject



## Demo Video
Coming soon

# From this on is still under construction


## Fixed Machines

| Machine ID | Type | Facility | Technician |
|---|---|---|---|
| compressor-01 | compressor | plant-north | m.torres@acme-plant.com |
| compressor-02 | compressor | plant-north | m.torres@acme-plant.com |
| pump-03 | pump | plant-south | j.chen@acme-plant.com |
| turbine-04 | turbine | plant-south | r.patel@acme-plant.com |

## Agents

- **maintenance_triage_agent** — triggered per Kafka alert. Uses consolidated
  `maintenance_history_lookup` tool (bundled SQLite), `kafka_stream_window`,
  `kafka_threshold_crossed`, `consult_investigator`, then emails the technician.
- **db_investigator_agent** — read-only. Chat-embedded in the app. Tools:
  `list_tables`, `describe_table`, `run_read_only_query`, `recent_anomalies`,
  `kafka_stream_window`, `kafka_threshold_crossed`.
  
## Demo Modes

| `DEMO` | Description |
|---|---|
| `2` | Simulated Kafka (fake sensors), real Postgres + Orchestrate |
| `4` | Full production: real Kafka + Postgres + Orchestrate (default) |

Repository setup:
- Clone `https://github.com/vyaswanth965/agentic-predictive-maintenance-confluent-watsonx.git`
- Checkout branch `version0`
- Change into `./usecases/maintenance`

## Quick Start (DEMO=2)

### [Quickstart guide](./lab/QUICKSTART-DEMO-2.md)
> Setup takes about ~10 minutes, simulates the Confluent portion, and needs a watsonx Orchestrate environment.

## Full Production (DEMO=4)

### [Quickstart guide](./lab/QUICKSTART-DEMO-4.md)
> Setup takes about ~15–30 minutes and needs Confluent Cloud plus watsonx Orchestrate. ->
