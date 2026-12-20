# Orchestrate Setup

This is the third guide in the manual setup chain. It interleaves the
Orchestrate registration work with the Code Engine deploy so that
**each tool is uploaded exactly once** — no duplicated effort.

By the end, your `.env` will have all the agent UUIDs and CE app URLs
populated, and your Orchestrate tenant will have both agents fully
wired (with all tools attached + the email tool + the maintenance
manual knowledge base).

The flow:

| Phase | What you do | What gets produced |
|---|---|---|
| **Part 1** | Local `.env` setup | 5 tenant URLs + `WO_API_KEY` |
| **Part 2** | Pre-deploy Orchestrate work — create both agents (no tools attached yet) and upload the URL-independent tools | `WO_INVESTIGATOR_AGENT_ID`, `WO_TRIAGE_AGENT_ID`, KB, history-bundle, `consult_investigator` registered |
| **Part 3** | Run Code Engine deploy | All 4 CE apps deployed (bridge included, since the triage UUID is now in `.env`); `INVESTIGATOR_API_URL` populated |
| **Part 4** | Post-deploy Orchestrate wiring — upload the remaining tools, attach tools to agents, attach email tool | Demo end-to-end live |

> Most of the work in this guide is UI-driven, but **Part 2.2 still uses
> the Orchestrate ADK CLI** (the history-bundle tool ships as multiple
> files and the UI doesn't accept multi-file uploads), and **Part 3 runs
> `code-engine-deploy.sh`**. Plan to have a terminal handy for those two
> steps even though the rest is web-UI clicks.

## Table of contents

- [Prerequisites](#prerequisites)
- [What you'll fill in](#what-youll-fill-in)
- [Part 1 — Local `.env` setup](#part-1--local-env-setup)
  - [1.1 Derive the remaining tenant URLs from your Orchestrate instance CRN](#11-derive-the-remaining-tenant-urls-from-your-orchestrate-instance-crn)
- [Part 2 — Pre-deploy Orchestrate setup](#part-2--pre-deploy-orchestrate-setup)
  - [2.1 Upload the runbook knowledge base](#21-upload-the-runbook-knowledge-base)
  - [2.2 Import the history-bundle tool (CLI required)](#22-import-the-history-bundle-tool-cli-required)
  - [2.3 Create `db_investigator_agent` (without tools attached)](#23-create-db_investigator_agent-without-tools-attached)
  - [2.4 Substitute `consult_investigator` placeholders and upload](#24-substitute-consult_investigator-placeholders-and-upload)
  - [2.5 Create `maintenance_triage_agent` (without tools attached)](#25-create-maintenance_triage_agent-without-tools-attached)
- [Part 3 — Run the Code Engine deploy](#part-3--run-the-code-engine-deploy)
- [Part 4 — Post-deploy Orchestrate wiring](#part-4--post-deploy-orchestrate-wiring)
  - [4.1 Substitute `INVESTIGATOR_API_URL` and upload the remaining tools](#41-substitute-investigator_api_url-and-upload-the-remaining-tools)
  - [4.2 Attach tools to both agents](#42-attach-tools-to-both-agents)
  - [4.3 Attach the email tool to the triage agent](#43-attach-the-email-tool-to-the-triage-agent)
- [Verification](#verification)
- [Next](#next)

## Prerequisites

Before starting, you should have:

1. **Finished [IBM Cloud Setup](./ibm-cloud-setup.md)** — SSH key in GitHub
   Enterprise, an IBM Cloud API key copied somewhere safe, and a
   provisioned watsonx Orchestrate instance you've launched once.
2. **Finished [Confluent Setup](../lab/confluent-overview.md)** — environment,
   Kafka cluster, API keys, Schema Registry key, topics, and Flink
   compute pool, with all eight `CONFLUENT_*` values populated in
   `.env`. This is required before Part 3 (the Code Engine deploy),
   because the deploy bakes the Confluent credentials into
   `pm-app-secrets-<UUID>` for the `simulator` and `bridge` containers. If you
   run Part 3 with empty `CONFLUENT_*` values, the deploy succeeds but
   the containers fail at first Kafka call — silently, until you tail
   their logs.
3. **Repo cloned and `.env` seeded** with `WO_INSTANCE` and `WO_API_KEY`
   — done at the end of [ibm-cloud-setup.md](./ibm-cloud-setup.md#clone-the-repo-and-seed-env).
   The `CONFLUENT_*` values from confluent-setup should also be in `.env`
   by now.
4. **Access to the Orchestrate Agent Builder UI** — sign in via the URL
   you copied in ibm-cloud-setup.
5. **Local CLI tools** for Part 2.2 and Part 3: `ibmcloud`, `jq`,
   `git`, `confluent` CLI, plus a Python venv with
   `ibm-watsonx-orchestrate` installed:
   ```bash
   uv venv
   source .venv/bin/activate
   uv pip install ibm-watsonx-orchestrate
   ```


## What you'll fill in

Eight `.env` values land by the end. The table shows when each one is
populated:

| Variable | Phase populated | Source |
|---|---|---|
| `WO_INSTANCE` | (already done) | Pasted in [ibm-cloud-setup.md "Clone the repo and seed `.env`"](./ibm-cloud-setup.md#clone-the-repo-and-seed-env) |
| `WO_API_KEY` | (already done) | Pasted in [ibm-cloud-setup.md "Clone the repo and seed `.env`"](./ibm-cloud-setup.md#clone-the-repo-and-seed-env) |
| `WO_CRN` | Part 1.1 | Copied from IBM Cloud instance details |
| `WO_ORCHESTRATION_ID` | Part 1.1 | Built from CRN parts (`<account>_<instance>`) |
| `WO_HOST_URL` | Part 1.1 | Built from region |
| `WO_DEPLOYMENT_PLATFORM` | Part 1.1 | Constant `ibmcloud` |
| `WO_INVESTIGATOR_AGENT_ID` | Part 2.3 | UUID from agent creation |
| `WO_TRIAGE_AGENT_ID` | Part 2.5 | UUID from agent creation |
| `INVESTIGATOR_API_URL`, `SIMULATOR_CONTROL_URL`, `APP_URL` | Part 3 | Auto-written by `code-engine-deploy.sh` |

`code-engine-deploy.sh` also requires participant identity:

| Variable | Source |
|---|---|
| `FIRST_NAME` | Prompted during deploy if missing |
| `LAST_NAME` | Prompted during deploy if missing |
| `EMAIL` | Prompted during deploy if missing; used as the alert email recipient |
| `PARTICIPANT_UUID` | Auto-generated once from initials plus random hex, then reused |

Use `PARTICIPANT_UUID` for participant-specific Orchestrate names. For
agent names, replace hyphens with underscores. Example:

- MCP toolkit name after the MCP workstream lands: `maintenance-tools-mp-a3f7`
- Triage agent name: `maintenance_triage_agent_mp_a3f7`
- Investigator agent name: `db_investigator_agent_mp_a3f7`

Individual tool names stay clean (`list_tables`, `recent_anomalies`,
`consult_investigator`, and so on). The participant suffix belongs on
the toolkit and agent names, not each tool.

## Part 1 — Local `.env` setup

This whole part is just editing `.env` — no Orchestrate API calls yet.

### 1.1 Derive the remaining tenant URLs from your Orchestrate instance CRN

`WO_INSTANCE` and `WO_API_KEY` are already in `.env` from
[ibm-cloud-setup](./ibm-cloud-setup.md#clone-the-repo-and-seed-env).
The four remaining `WO_*` values all come from a single source: your
provisioned watsonx Orchestrate service instance's CRN.

Open the [IBM Cloud Resource list](https://cloud.ibm.com/resources),
expand **AI / Machine Learning**, and click your `watsonx Orchestrate`
entry.

*(screenshot here — IBM Cloud resource list with Orchestrate row)*

On the instance details page, find the **CRN** field. It looks like:

```
crn:v1:bluemix:public:watsonx-orchestrate:us-south:a/<account-id>:abc12345-6789-1234-5678-abcdef012345::
```

Copy the entire string. The CRN has 8 colon-separated fields:

```
crn : v1 : bluemix : public : watsonx-orchestrate : <region> : a/<account-id> : <instance-id> :
   1   2     3        4              5                6           7                  8
```

Now derive the four vars:

| Var | Formula | Example |
|---|---|---|
| `WO_CRN` | The full CRN string | `crn:v1:bluemix:public:watsonx-orchestrate:us-south:a/<account-id>:abc12345-...:` |
| `WO_ORCHESTRATION_ID` | `<account-id>_<instance-id>` (drop the `a/` prefix; join with underscore) | `<account-id>_abc12345-6789-1234-5678-abcdef012345` |
| `WO_HOST_URL` | `https://<region>.watson-orchestrate.cloud.ibm.com` | `https://us-south.watson-orchestrate.cloud.ibm.com` |
| `WO_DEPLOYMENT_PLATFORM` | Constant | `ibmcloud` |

Paste all four into `.env`:

```env
WO_CRN=crn:v1:bluemix:public:watsonx-orchestrate:us-south:a/...
WO_ORCHESTRATION_ID=...
WO_HOST_URL=https://us-south.watson-orchestrate.cloud.ibm.com
WO_DEPLOYMENT_PLATFORM=ibmcloud
```

> Verify `WO_INSTANCE` and `WO_API_KEY` from ibm-cloud-setup are also
> present:
>
> ```bash
> grep -E "^(WO_INSTANCE|WO_API_KEY)=" .env
> ```
>
> Both should be non-empty. If either is missing, jump back to
> [ibm-cloud-setup "Clone the repo and seed `.env`"](./ibm-cloud-setup.md#clone-the-repo-and-seed-env)
> and paste them in before continuing.

## Part 2 — Pre-deploy Orchestrate setup

The goal of this part is to **register the two agents** so that
`code-engine-deploy.sh` (Part 3) has the agent UUIDs it needs to deploy
the bridge consumer. We also upload the tools that don't depend on
`INVESTIGATOR_API_URL` — the rest will go up in Part 4 once that URL
exists.

### 2.1 Upload the runbook knowledge base

First, build the runbook PDF if it doesn't exist:

```bash
cd one-time && ./build.sh && cd ..
```

This produces `one-time/runbook.pdf` from the Typst source.

In the Orchestrate UI: **Agent Builder** → **Knowledge Bases** →
**+ New knowledge base**.

- **Name**: must match the `knowledge_base:` field in
  `orchestrate/agents/maintenance_triage_agent.yaml` (currently
  `maintenance_manual`). Otherwise the triage agent won't find it.
- **Description**: short summary, e.g. *"Rotating Equipment Maintenance
  Manual (Rev 2.4) — symptom → option mapping for compressors, pumps,
  turbines."*
- Upload `one-time/runbook.pdf`.
- Save.

*(screenshot here — Knowledge Bases page with the New button)*

### 2.2 Import the history-bundle tool (CLI required)

The `maintenance_history_lookup` tool ships as three files in
`orchestrate/tools/history-bundle/`:

- `maintenance_history_lookup.py` (the tool entry point)
- `maintenance.sqlite` (a snapshot of the seed data)
- `requirements.txt` (sqlite3 dependency)

The Orchestrate UI doesn't support multi-file Python tools, so this is
the one place you must use the ADK CLI. Three commands:

```bash
# 1. Build the SQLite snapshot if missing:
[ -f orchestrate/tools/history-bundle/maintenance.sqlite ] || \
    bash orchestrate/tools/history-bundle/build.sh

# 2. Register and activate your Orchestrate ADK env (one-time per shell):
orchestrate env add -n wxo -u "$WO_INSTANCE" --type ibm_iam
orchestrate env activate wxo --api-key "$WO_API_KEY"

# 3. Import the bundle with --package-root so all three files travel together:
orchestrate tools import \
    --kind python \
    --file orchestrate/tools/history-bundle/maintenance_history_lookup.py \
    --package-root orchestrate/tools/history-bundle \
    --requirements-file orchestrate/tools/history-bundle/requirements.txt
```

(If the env was already added on a previous run, the second command will
prompt y/N to overwrite — answer `n`. Or skip it entirely if your CLI
remembers the env from last time.)

The tool now appears in the Orchestrate UI under **Tools** as
`maintenance_history_lookup`. You'll attach it to the triage agent in
Part 4.2.

### 2.3 Create `db_investigator_agent` (without tools attached)

You're going to create the agent **shell** here — name, instructions,
LLM, knowledge base — but NOT attach tools. Tools all need
`INVESTIGATOR_API_URL`, which doesn't exist until Part 3. We come back
in Part 4.2 to attach them.

In the Orchestrate UI: **Agent Builder** → **Agents** → **+ New agent**.

Fill in fields by copying from `orchestrate/agents/db_investigator_agent.yaml`:

| YAML field | UI field |
|---|---|
| `name: db_investigator_agent` | Name. Use `db_investigator_agent_<PARTICIPANT_UUID with - changed to _>` |
| `display_name: Investigator Agent` | Display name |
| `description: Read-only investigator…` | Description |
| `instructions: \|` (long block) | Instructions / system prompt — paste verbatim |
| `llm: groq/openai/gpt-oss-120b` | Model |
| `tools:` | **Skip — leave empty for now.** |
| `knowledge_base: maintenance_manual` | Knowledge base — attach `maintenance_manual` from Part 2.1 |

Save. The agent now exists with no tools and one knowledge base. That's
fine — it's not callable yet, but it has a UUID.

**Copy the agent's UUID** (visible on the agent's detail page — looks
like `7f8e9a3b-1234-...`) and paste into `.env`:

```env
WO_INVESTIGATOR_AGENT_ID=<paste-the-UUID-here>
```

*(screenshot here — agent details page with UUID highlighted)*

### 2.4 Substitute `consult_investigator` placeholders and upload

Now that you have `WO_INVESTIGATOR_AGENT_ID`, you can fill in the three
placeholders in `consult_investigator.py` and upload it once:

1. Open `orchestrate/tools/consult_investigator.py` in your editor.
2. Substitute three placeholders:

   | Placeholder | Replace with |
   |---|---|
   | `__WO_INSTANCE__` | Your `WO_INSTANCE` value (from Part 1.1) |
   | `__WO_API_KEY__` | Your `WO_API_KEY` value (from Part 1.2) |
   | `__WO_INVESTIGATOR_AGENT_ID__` | Your `WO_INVESTIGATOR_AGENT_ID` value (from Part 2.3) |

3. In the Orchestrate UI: **Tools** → **+ New tool** → **Python** →
   upload `consult_investigator.py` → save.

This is the tool the triage agent will use to ask the investigator
agent free-form questions about the database.

> Don't put real secrets in the file and commit it. After uploading,
> revert your changes to `consult_investigator.py` (e.g.,
> `git checkout orchestrate/tools/consult_investigator.py`) so the
> placeholders go back to placeholders in your working tree.

### 2.5 Create `maintenance_triage_agent` (without tools attached)

Same pattern as 2.3, but with `maintenance_triage_agent.yaml`. Again,
**leave tools empty for now** — we'll attach them in Part 4.2.

| YAML field | UI value |
|---|---|
| Name | `maintenance_triage_agent_<PARTICIPANT_UUID with - changed to _>` |
| Display name | `Maintenance Agent` |
| Description | (paste from YAML) |
| Instructions | Paste the long block from the YAML — includes the 12-step per-alert workflow, severity thresholds, email body template |
| Model | `groq/openai/gpt-oss-120b` |
| Tools | **Skip — leave empty for now.** |
| Knowledge base | `maintenance_manual` |

Save. Copy the UUID into `.env`:

```env
WO_TRIAGE_AGENT_ID=<paste-the-UUID-here>
```

At this point, your `.env` has all the values `code-engine-deploy.sh`
needs:

```bash
grep -E "^(WO_API_KEY|RESOURCE_GROUP|WO_TRIAGE_AGENT_ID|WO_INVESTIGATOR_AGENT_ID|WO_INSTANCE|WO_HOST_URL|WO_CRN|WO_ORCHESTRATION_ID|WO_DEPLOYMENT_PLATFORM)=" .env
```

All nine should be non-empty.

## Part 3 — Run the Code Engine deploy

This step deploys all four CE apps (`investigator-api-<UUID>`,
`simulator-<UUID>`, `app-<UUID>`, `bridge-<UUID>`) and writes the
resolved URLs back into `.env`. Most
relevantly, it produces `INVESTIGATOR_API_URL` — which Part 4.1 needs.

```bash
./deploy/code-engine-deploy.sh
```

What this does:

- Logs in to IBM Cloud using `WO_API_KEY` from `.env`.
- Builds 4 container images from this repo, each suffixed with
  `PARTICIPANT_UUID` (investigator-api, simulator, app, bridge).
- Creates the `pm-app-secrets-<UUID>` Code Engine secret bundle from
  `.env`.
- Deploys each app with the right env vars wired in. The `bridge` app
  gets `WO_TRIAGE_AGENT_ID` (from Part 2.5) so it can POST to the triage
  agent.
- Writes `INVESTIGATOR_API_URL`, `SIMULATOR_CONTROL_URL`, and `APP_URL`
  back into `.env`.

Total time: ~5 minutes. When it finishes, check that the URLs landed:

```bash
grep -E "^(INVESTIGATOR_API_URL|SIMULATOR_CONTROL_URL|APP_URL)=" .env
```

All three should be non-empty `https://` URLs.

> If `bridge` is missing from the deploy output, your `WO_TRIAGE_AGENT_ID`
> wasn't set when the deploy ran. Re-run the deploy script — the bridge
> step is gated on that var being set.

## Part 4 — Post-deploy Orchestrate wiring

Now that `INVESTIGATOR_API_URL` exists in `.env`, you can finish the
tool registration and attachment.

### 4.1 Substitute `INVESTIGATOR_API_URL` and upload the remaining tools

Six tool files have a single placeholder `__INVESTIGATOR_API_URL__`.
Substitute the real URL in each, then upload each one once via the UI:

| File | Placeholder | Replace with |
|---|---|---|
| `list_tables.py` | `__INVESTIGATOR_API_URL__` | Your `INVESTIGATOR_API_URL` (from Part 3) |
| `describe_table.py` | same | same |
| `run_read_only_query.py` | same | same |
| `recent_anomalies.py` | same | same |
| `kafka_stream_window.py` | same | same |
| `kafka_threshold_crossed.py` | same | same |

For each file, in the Orchestrate UI: **Tools** → **+ New tool** →
**Python** → upload → save.

After this, all 8 tools (the 6 above + `consult_investigator` from 2.4
+ `maintenance_history_lookup` from 2.2) are registered in your tenant.

> Same hygiene note as Part 2.4: don't commit the substituted versions.
> Revert with `git checkout orchestrate/tools/*.py` after uploading.

### 4.2 Attach tools to both agents

The agent shells you created in Parts 2.3 and 2.5 don't have tools yet.
Attach them now.

**Your `db_investigator_agent_<UUID>` agent** — open the agent in the UI,
click the Tools section, attach these six:

- `list_tables`
- `describe_table`
- `run_read_only_query`
- `recent_anomalies`
- `kafka_stream_window`
- `kafka_threshold_crossed`

Save.

**Your `maintenance_triage_agent_<UUID>` agent** — same pattern, but with
these four:

- `maintenance_history_lookup`
- `kafka_stream_window`
- `kafka_threshold_crossed`
- `consult_investigator`

Save.

*(screenshot here — agent's tools panel showing attachments)*

### 4.3 Attach the email tool to the triage agent

The triage agent's instructions reference Orchestrate's native email tool
to send the alert summary. The tool is **not attached automatically** —
attach it manually from the agent builder catalog:

1. Open your `maintenance_triage_agent_<UUID>` in the UI.
2. **Tools** → **+ Add tool** → search the catalog for **Email** (or
   *"Send email"*).
3. Add it to the agent.
4. Save.

> If you skip this step, the triage flow still runs end-to-end — the
> agent's reasoning, history lookups, and runbook retrieval all work —
> but no email gets sent and the agent's response will note that
> `technician_email` was unreachable.

## Verification

In the Orchestrate UI:

- **Agents** list shows both participant-suffixed agents, for example
  `db_investigator_agent_mp_a3f7` and
  `maintenance_triage_agent_mp_a3f7`.
- `db_investigator_agent_<UUID>` has 6 tools attached + `maintenance_manual`
  knowledge base.
- `maintenance_triage_agent_<UUID>` has 4 tools + Email + `maintenance_manual`
  knowledge base.

In your local `.env`:

```bash
grep -E "^(WO_CRN|WO_ORCHESTRATION_ID|WO_HOST_URL|WO_INSTANCE|WO_DEPLOYMENT_PLATFORM|WO_API_KEY|WO_TRIAGE_AGENT_ID|WO_INVESTIGATOR_AGENT_ID|INVESTIGATOR_API_URL|SIMULATOR_CONTROL_URL|APP_URL)=" .env
```

All eleven should be non-empty.

In the Code Engine project:

```bash
ibmcloud ce app list
```

Four apps: `investigator-api-<UUID>`, `simulator-<UUID>`, `app-<UUID>`,
`bridge-<UUID>`. All should show **Ready**.

## Next

[Run Demo](./run-demo.md) — start the simulator, submit the Flink ML
SQL files in the workspace, trigger your first inject, and watch the
end-to-end pipeline fire.
