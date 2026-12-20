# Agentic predictive maintenance with Confluent Cloud and watsonx Orchestrate

A two-part blog series on a real-time predictive-maintenance pipeline:
simulated sensors publish to Confluent Cloud, Flink SQL runs ARIMA anomaly
detection in the stream, and each alert triggers a watsonx Orchestrate agent
that looks up history, parts and the runbook, then emails a technician.

| Part | Post |
|---|---|
| 1 | [Architecture](./01-architecture-agentic-predictive-maintenance.md) |
| 2 | [Hands-on setup guide](./02-hands-on-setup-guide.md) |

- `images/` holds the diagrams used in the posts (PNG).
- `diagrams/` holds the Mermaid sources and render config. To regenerate an image:
  `npx -p @mermaid-js/mermaid-cli mmdc -i diagrams/<name>.mmd -o images/<name>.png -c diagrams/mermaid.config.json -p diagrams/puppeteer.json --scale 2`

This repository contains the write-up only. The posts are based on a lab
exercise whose source code is not included here.
