# Agentic predictive maintenance with Confluent Cloud and watsonx Orchestrate

A two-part blog series and the lab code behind it. Simulated sensors publish to
Confluent Cloud, Flink SQL runs ARIMA anomaly detection in the stream, and each
alert triggers a watsonx Orchestrate agent that looks up history, parts and the
runbook, then emails a technician.

## The posts

| Part | Post |
|---|---|
| 1 | [Architecture](./01-architecture-agentic-predictive-maintenance.md) |
| 2 | [Hands-on setup guide](./02-hands-on-setup-guide.md) |

## Repository layout

| Path | Contents |
|---|---|
| `usecases/maintenance/lab/` | Flink SQL, simulator and bridge, Orchestrate agents, tools and knowledge base |
| `usecases/maintenance/demo/` | Setup and demo walkthroughs |
| `usecases/maintenance/assets/` | Screenshots and images used by the walkthroughs |
| `instructor/maintenance/` | Backend: Investigator API, MCP server, Postgres, Docker Compose |
| `images/`, `diagrams/` | Diagrams for the posts (PNG) and their Mermaid sources |

To regenerate a diagram image:
`npx -p @mermaid-js/mermaid-cli mmdc -i diagrams/<name>.mmd -o images/<name>.png -c diagrams/mermaid.config.json -p diagrams/puppeteer.json --scale 2`

## Configuration and secrets

No credentials are committed. Copy `usecases/maintenance/lab/.env.example` to
`.env` and `instructor/maintenance/deploy/.env.example` to `.env`, then fill in
your own values. Placeholders such as `YOUR_MAXIMO_API_KEY` in the optional
`Maximo_AI_agent/` folder must be replaced before use.

## Provenance

The lab code was adapted from an IBM client-bootcamp exercise. Some files still
refer to IBM-internal setup steps and environments that you will not have access
to. Part 2 of the blog follows the path that works without them.
