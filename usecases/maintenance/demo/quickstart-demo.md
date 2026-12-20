# Quickstart — DEMO 4

DEMO 4 is the full production path: real Confluent Cloud Kafka + Flink ML
anomaly detection, real Postgres, real watsonx Orchestrate. This guide walks
you through the IBM Cloud + Orchestrate setup plus the steps to fill in the
`CONFLUENT_*` variables in `.env`.

## Table of contents

- [Prerequisites](#prerequisites)
  - [A note on shell comments](#a-note-on-shell-comments)
  - [Installing the Confluent CLI](#installing-the-confluent-cli)
- [Clone the repo and prep `.env`](#clone-the-repo-and-prep-env)
- [Order of operations](#order-of-operations)
- [Part A — Populate the Confluent variables in `.env`](#part-a--populate-the-confluent-variables-in-env)
  - [A.1 — Pick (or create) an environment](#a1--pick-or-create-an-environment--confluent_environment_id)
  - [A.2 — Pick (or create) a Kafka cluster](#a2--pick-or-create-a-kafka-cluster--confluent_cluster_id--confluent_bootstrap_servers)
  - [A.3 — Create a Kafka API key](#a3--create-a-kafka-api-key--confluent_api_key--confluent_api_secret)
  - [A.4 — Get the Schema Registry endpoint](#a4--get-the-schema-registry-endpoint--confluent_schema_registry_url)
  - [A.5 — Create a Schema Registry API key](#a5--create-a-schema-registry-api-key--confluent_sr_api_key--confluent_sr_api_secret)
  - [A.6 — Create the Kafka topics](#a6--create-the-kafka-topics)
  - [A.7 — Ensure a Flink compute pool exists](#a7--ensure-a-flink-compute-pool-exists)
  - [A.8 — Sanity-check `.env` for unreplaced placeholders](#a8--sanity-check-env-for-unreplaced-placeholders)
- [Part B — Orchestrate + Code Engine deploy](#part-b--orchestrate--code-engine-deploy)
  - [B.1 — Login to IBM Cloud](#b1--login-to-ibm-cloud)
  - [B.2 — Bootstrap the Orchestrate tenant vars](#b2--bootstrap-the-orchestrate-tenant-vars)
  - [B.3 — Import tools, knowledge base, and agents](#b3--import-tools-knowledge-base-and-agents)
  - [B.4 — Disable embed security](#b4--disable-embed-security)
  - [B.5 — Build + deploy 4 CE apps](#b5--build--deploy-4-ce-apps)
  - [B.6 — Re-import to point Orchestrate tools at the deployed CE URLs](#b6--re-import-to-point-orchestrate-tools-at-the-deployed-ce-urls)
- [Part C — Flink ML pipeline](#part-c--flink-ml-pipeline)
  - [C.1 — Start the simulator from the admin panel](#c1--start-the-simulator-from-the-admin-panel)
  - [C.2 — Run the SQL files in the Flink workspace](#c2--run-the-sql-files-in-the-flink-workspace)
  - [C.3 — Trigger the triage flow](#c3--trigger-the-triage-flow)
- [Run](#run)
- [Rebuilding the historical bundle after editing the seed](#rebuilding-the-historical-bundle-after-editing-the-seed)
- [If something breaks](#if-something-breaks)

## Prerequisites

You should already have:

1. **IBM Cloud API key**, **resource group**, and a provisioned **watsonx
   Orchestrate** instance.
2. Local tools: `ibmcloud`, `confluent` CLI, `jq`, `git`, Python 3.12+,
   `sqlite3`, and `uv` (or `pip`). Python and uv are **required**:
   `./orchestrate/import.sh` invokes the `orchestrate` ADK CLI (a Python
   package — see the venv step below) to register tools and agents in your
   tenant, and `history-bundle/build.sh` uses Python + sqlite3 to compile the
   triage agent's data bundle.
3. A **Confluent Cloud** account with access to create environments, clusters,
   and API keys. You also need a Flink compute pool in the same region as the
   Kafka cluster (used for the ML anomaly detection SQL).

If you don't have `uv` yet:

```bash
brew install uv
```

Or use the cross-platform installer (works on macOS, Linux, WSL):

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

You can substitute plain `pip` everywhere `uv pip` appears below — uv is just
faster.

### A note on shell comments

Code blocks throughout this guide use inline `# …` comments. **zsh's
interactive mode doesn't treat `#` as a comment by default**, so pasting
those lines verbatim will fail with errors like *"unknown command '#'"* or
*"command not found: --save"*. Before pasting anything, run:

```bash
setopt interactive_comments
```

Or persist it across sessions:

```bash
echo "setopt interactive_comments" >> ~/.zshrc
```

Bash users don't need this — `#` is always a comment in bash.

### Installing the Confluent CLI

If you don't have it yet, on macOS via Homebrew:

```bash
brew install confluentinc/tap/cli
confluent login --save
```

`--save` persists your credentials across sessions so you don't have to
re-auth every hour. If brew gives you trouble (the tap occasionally has
hiccups), use Confluent's direct install script instead:

```bash
curl -sL --http1.1 https://cnfl.io/cli | sudo sh -s -- -b /usr/local/bin
confluent login --save
```

## Clone the repo and prep `.env`

If you haven't already, first clone the repo and seed your `.env` from the
example. Every command in the rest of this guide is run from
`usecases/maintenance/lab/`.

```bash
git clone https://github.com/vyaswanth965/agentic-predictive-maintenance-confluent-watsonx.git
cd agentic-predictive-maintenance-confluent-watsonx
cd ./usecases/maintenance/lab
cp .env.example .env
```

Now create a Python virtual environment and install the Orchestrate ADK CLI
inside it. `import.sh` resolves `orchestrate` from `PATH`, so as long as the
venv is **activated** when you run it, that's where the CLI comes from.

```bash
uv venv
source .venv/bin/activate
uv pip install ibm-watsonx-orchestrate
```

Verify the CLI is reachable from this shell:

```bash
which orchestrate         # should resolve under .venv/bin/
orchestrate --version
```

> If you opened a new terminal later (e.g. for Part B), re-activate the venv
> with `source .venv/bin/activate` from `usecases/maintenance/lab/` before
> running `import.sh`.

Open `.env` in your editor and fill in these two values now (Part A handles
the eight `CONFLUENT_*` vars next):

```env
WO_API_KEY=<your IBM Cloud API key — same key authenticates Orchestrate>
RESOURCE_GROUP=<your TechZone environment ID / resource group name>
```

`WO_API_KEY` doubles as the IBM Cloud API key for `ibmcloud login` later in
Part B — they're the same key. Don't create two.

> 💡 **Finding `RESOURCE_GROUP`:** once `ibmcloud` is installed and you've
> logged in (`ibmcloud login --apikey <WO_API_KEY> -r us-south`), run:
>
> ```bash
> ibmcloud resource groups
> ```
>
> Paste the **Name** column into `RESOURCE_GROUP`. For TechZone environments
> it typically looks like `eid-XXXXXXXXXXXXXXXXXXXXXXXXX`. If you only see
> one row, that's the one. (You can fill this in before or after Part B.1's
> login command — `code-engine-deploy.sh` only reads it at B.5.)

## Order of operations

The three parts below are sequential — earlier parts produce the inputs the
next part consumes:

1. **Part A** populates the eight `CONFLUENT_*` vars in `.env` and creates the
   two Kafka topics. Must finish before Part B, because…
2. **Part B** runs `code-engine-deploy.sh`, which reads `.env` and seals the
   Confluent + Orchestrate secrets into the `pm-app-secrets` Code Engine
   bundle. The deployed `simulator` container picks them up at start time.
3. **Part C** uses the deployed simulator to register the `sensor-readings`
   JSON schema in Schema Registry, then runs the Flink ML SQL on top of it.

If you populate `.env` partially and then run Part B, the apps will deploy
with empty Confluent credentials and crash at first Kafka call — re-run
`code-engine-deploy.sh` after filling in the missing values to refresh
`pm-app-secrets`.

## Part A — Populate the Confluent variables in `.env`

The eight Confluent variables in `.env.example` come from your Confluent Cloud
account. The block looks like this:

```env
CONFLUENT_BOOTSTRAP_SERVERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
CONFLUENT_API_KEY=your-confluent-api-key
CONFLUENT_API_SECRET=your-confluent-api-secret
CONFLUENT_SCHEMA_REGISTRY_URL=https://psrc-xxxxx.us-east-1.aws.confluent.cloud
CONFLUENT_SR_API_KEY=your-sr-api-key
CONFLUENT_SR_API_SECRET=your-sr-api-secret
CONFLUENT_ENVIRONMENT_ID=env-xxxxx
CONFLUENT_CLUSTER_ID=lkc-xxxxx
```

Open two terminals — one for the Confluent CLI, one for editing `.env`.

### A.1 — Pick (or create) an environment → `CONFLUENT_ENVIRONMENT_ID`

```bash
confluent environment list
# If you need a new one:
# confluent environment create maintenance-demo --governance-package essentials
confluent environment use env-xxxxx        # paste your env ID
```

Copy the `env-xxxxx` ID into `.env` as `CONFLUENT_ENVIRONMENT_ID`.

> The `--governance-package essentials` flag enables Schema Registry on the
> environment. If you reuse an existing environment, make sure governance is
> already enabled (otherwise A.5 will fail).

### A.2 — Pick (or create) a Kafka cluster → `CONFLUENT_CLUSTER_ID` + `CONFLUENT_BOOTSTRAP_SERVERS`

```bash
confluent kafka cluster list
# If you need a new one (Basic is fine for the demo):
# confluent kafka cluster create maintenance --cloud aws --region us-east-1 --type basic
confluent kafka cluster use lkc-xxxxx
confluent kafka cluster describe lkc-xxxxx
```

From the `describe` output:

- `ID` (looks like `lkc-619z3` — five chars) → paste into `.env` as `CONFLUENT_CLUSTER_ID`
- `Endpoint` line shows something like `SASL_SSL://pkc-619z3.us-east-1.aws.confluent.cloud:9092`. **Strip the `SASL_SSL://` prefix** — keep only `host:port`. Paste into `.env` as `CONFLUENT_BOOTSTRAP_SERVERS`.

A real bootstrap value looks like this (yours will differ):
```
CONFLUENT_BOOTSTRAP_SERVERS=pkc-619z3.us-east-1.aws.confluent.cloud:9092
```

> ⚠️ **Don't leave the `pkc-xxxxx` placeholder in `.env`.** That's the
> stub value from `.env.example`. If you forget to replace it, the simulator
> will fail at runtime with `Failed to resolve 'pkc-xxxxx...': Name or service
> not known` and you won't notice until you tail the container logs.

Quick check — your real value should NOT contain `xxxxx`:

```bash
grep ^CONFLUENT_BOOTSTRAP_SERVERS .env
# expected: CONFLUENT_BOOTSTRAP_SERVERS=pkc-XXXXX.<region>.<cloud>.confluent.cloud:9092
# where XXXXX is a real five-char identifier, not the literal string "xxxxx"
```

### A.3 — Create a Kafka API key → `CONFLUENT_API_KEY` + `CONFLUENT_API_SECRET`

```bash
confluent api-key create --resource lkc-xxxxx --description "maintenance-demo kafka"
```

The output prints the key and secret **once** — copy both into `.env` as
`CONFLUENT_API_KEY` and `CONFLUENT_API_SECRET` immediately.

### A.4 — Get the Schema Registry endpoint → `CONFLUENT_SCHEMA_REGISTRY_URL`

```bash
confluent schema-registry cluster describe
```

Copy `Endpoint URL` (`https://psrc-xxxxx...`) into `.env` as
`CONFLUENT_SCHEMA_REGISTRY_URL`.

### A.5 — Create a Schema Registry API key → `CONFLUENT_SR_API_KEY` + `CONFLUENT_SR_API_SECRET`

The SR resource ID is the `lsrc-xxxxx` shown in step A.4.

```bash
confluent api-key create --resource lsrc-xxxxx --description "maintenance-demo schema-registry"
```

Copy the key and secret into `.env` as `CONFLUENT_SR_API_KEY` /
`CONFLUENT_SR_API_SECRET`.

### A.6 — Create the Kafka topics

With all eight `CONFLUENT_*` vars set in `.env`, run the idempotent topic
creator:

```bash
./setup/setup_confluent.sh
```

This creates `sensor-readings` and `equipment-alerts` (4 partitions each).
Don't run the Flink SQL yet — the `sensor-readings` schema doesn't exist in
Schema Registry until the producer runs once, and the producer is the
deployed `simulator` container (Part B). Flink work happens in Part C.

### A.7 — Ensure a Flink compute pool exists

Part C runs SQL in the Confluent Cloud Flink workspace. That workspace
requires a **compute pool** in the same cloud + region as your Kafka cluster.
**List first — only create if you don't already have one in the right
region.** Most accounts already have at least one.

```bash
confluent flink compute-pool list
```

If the list is empty (or there's no pool in your cluster's region), create one:

```bash
confluent flink compute-pool create maintenance-pool \
    --cloud aws --region us-east-1 --max-cfu 10
```

Substitute `--cloud` / `--region` to match your Kafka cluster (from
`confluent kafka cluster describe` in A.2). The pool ID isn't needed in
`.env` — you'll select it interactively in the Flink workspace UI in Part C.

### A.8 — Sanity-check `.env` for unreplaced placeholders

Before moving on to Part B (which bakes `.env` into `pm-app-secrets`), make
sure none of the `.env.example` placeholder strings made it through. The
deploy will succeed even with bad values, but the simulator and bridge
containers will silently fail at runtime — and you'll only see it in
`ibmcloud ce app logs`.

```bash
grep -n -E "xxxxx|your-confluent|your-sr|your-instance-id|env-xxxxx|lkc-xxxxx" .env
```

**If this command prints anything**, you have one or more unreplaced
placeholders — go fix them in `.env` before continuing. Expected values:

| Var | What real values look like |
|---|---|
| `CONFLUENT_BOOTSTRAP_SERVERS` | `pkc-619z3.us-east-1.aws.confluent.cloud:9092` |
| `CONFLUENT_API_KEY` | 16-char alphanumeric string |
| `CONFLUENT_API_SECRET` | 64-char alphanumeric string |
| `CONFLUENT_SCHEMA_REGISTRY_URL` | `https://psrc-619z3.us-east-1.aws.confluent.cloud` |
| `CONFLUENT_SR_API_KEY` / `_SECRET` | Same shape as the Kafka pair, different values |
| `CONFLUENT_ENVIRONMENT_ID` | `env-r6q969` (six chars) |
| `CONFLUENT_CLUSTER_ID` | `lkc-619z3` (five chars) |

(IDs in the table are illustrative — yours will differ.)

When the grep returns no output, you're clean to start Part B.

## Part B — Orchestrate + Code Engine deploy

With `.env` now fully populated, the deploy script automatically wires the
Confluent secrets into the Code Engine apps. You should still be in
`usecases/maintenance/lab/` from the prep step above; if not, `cd` back there.
Verify `WO_API_KEY`, `RESOURCE_GROUP`, and all eight `CONFLUENT_*` vars are
filled in `.env` before continuing.

### B.1 — Login to IBM Cloud

Reads the key you put in `.env`. Same key that authenticates Orchestrate.

```bash
ibmcloud login --apikey "$(grep ^WO_API_KEY= .env | cut -d= -f2)" -r us-south \
    -g "$(grep ^RESOURCE_GROUP= .env | cut -d= -f2)"
```

### B.2 — Confirm the Orchestrate tenant vars

The deploy script now resolves the five tenant vars (`WO_CRN`,
`WO_ORCHESTRATION_ID`, `WO_HOST_URL`, `WO_INSTANCE`,
`WO_DEPLOYMENT_PLATFORM`) automatically. Until W1/W2 remove the legacy
pre-deploy `import.sh` flow, confirm these values are present before the
import step. If they are empty, follow
[`orchestrate-setup.md` Part 1](./orchestrate-setup.md#part-1--local-env-setup)
to derive and paste them manually.

```bash
grep -E "^(WO_CRN|WO_ORCHESTRATION_ID|WO_HOST_URL|WO_INSTANCE|WO_DEPLOYMENT_PLATFORM)=" .env
```

### B.3 — Import tools, knowledge base, and agents

Registers the tool functions, uploads `runbook.pdf` as a knowledge base, imports both agents, and writes `WO_TRIAGE_AGENT_ID` + `WO_INVESTIGATOR_AGENT_ID` into `.env`.

```bash
./orchestrate/import.sh
```

### B.4 — Disable embed security

The IBM chat embed requires a signed JWT by default. Option 3 in this menu disables that so any browser can mount the chat widget anonymously — required for the dashboard's chat panel to work without auth wiring.

```bash
./orchestrate/embed-security-script.sh
# → menu: select (3) "Disable security and allow anonymous access" → type yes
```

### B.5 — Build + deploy 4 CE apps

`investigator-api`, `simulator`, `app`, and `bridge`. The deploy script reads the `CONFLUENT_*` + `WO_*` vars from `.env`, resolves the Orchestrate tenant vars from IBM Cloud when possible, and pushes them into the `pm-app-secrets-<UUID>` bundle so each container can reach Kafka and Orchestrate. Writes `APP_URL`, `INVESTIGATOR_API_URL`, `SIMULATOR_CONTROL_URL`, and `BRIDGE_URL` back into `.env`. The `bridge` app runs `orchestrate/alert_consumer.py` — it consumes `equipment-alerts` and POSTs each one to the triage agent.

```bash
./deploy/code-engine-deploy.sh
```

### B.6 — Re-import to point Orchestrate tools at the deployed CE URLs

The first import.sh ran with empty `INVESTIGATOR_API_URL`; this re-run picks up the URL the deploy just wrote into `.env` and bakes it into the tool definitions in your Orchestrate tenant.

```bash
./orchestrate/import.sh
```

> 💡 **Shortcut:** chain B.5 + B.6 with `&&` and walk away. Pass `-r` (or
> `--reuse-env`) to the second `import.sh` so it skips `orchestrate env add`
> — the env was already created by B.3 and re-adding it would either error
> out or trigger a y/N overwrite prompt that breaks the chain.
>
> ```bash
> ./deploy/code-engine-deploy.sh && ./orchestrate/import.sh -r
> ```
>
> The `&&` ensures the re-import only runs if the deploy succeeded — if
> deploy fails partway, the import is skipped automatically and you can
> diagnose without a half-imported tool catalog. (The only interactive
> script in Part B is `embed-security-script.sh` at B.4, which has the
> menu prompt — that one has to stay separate.)

At the end, step B.5 prints something like:
```
✅ Deployment complete.
  app                 https://app.XXXXX.us-south.codeengine.appdomain.cloud
  investigator-api    https://investigator-api.XXXXX.us-south.codeengine.appdomain.cloud  (embedded Postgres on :5432)
  simulator           https://simulator.XXXXX.us-south.codeengine.appdomain.cloud
  bridge              https://bridge.XXXXX.us-south.codeengine.appdomain.cloud  (alert consumer)
```

> If `bridge` is missing from the output, your `WO_TRIAGE_AGENT_ID` wasn't set
> when the deploy ran. Re-run `code-engine-deploy.sh` after the second
> `import.sh` finishes — the bridge step is gated on that var.

## Part C — Flink ML pipeline

The simulator container is now deployed but idle (it only emits when its
`running` flag is on). Use it to seed Schema Registry, then layer the Flink
SQL on top.

### C.1 — Start the simulator from the admin panel

Open `$APP_URL/Admin` and click **Start stream** (under the *Simulator*
heading). Within ~10 seconds the producer publishes its first
`sensor-readings` message, which registers the JSON schema with Schema
Registry under subject `sensor-readings-value`. From this point on, Flink
can see the topic in its catalog. Leave it running — the ML pipeline needs
continuous data.

> Equivalent CLI check (optional):
> ```bash
> curl -u "$CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET" \
>     "$CONFLUENT_SCHEMA_REGISTRY_URL/subjects" | jq
> # expect: ["sensor-readings-value"]
> ```

### C.2 — Run the SQL files in the Flink workspace

Confluent Cloud UI → your environment → **Flink** → your compute pool →
**SQL workspace**. Run the three files in this order:

1. **`flink/01_sensor_table.sql`** — `ALTER TABLE sensor-readings` to add the
   `event_time` column and a 5-second watermark. Requires the schema from
   step C.1 to exist.
2. **`flink/03_alerts_table.sql`** — `CREATE TABLE equipment-alerts` with
   `'value.format' = 'json-registry'`. Binds to the topic `setup_confluent.sh`
   already created and registers the value schema.
3. **`flink/02_anomaly_detection.sql`** — long-running `INSERT INTO
   equipment-alerts ...`. Tumbles `sensor-readings` into 10s windows, runs
   `ML_DETECT_ANOMALIES` (ARIMA), and writes flagged rows to the alerts
   topic. Leave this statement running for the duration of the demo.

> ⚠️ **One statement per Run click.** Confluent Cloud Flink's SQL workspace
> doesn't accept multiple statements in a single submission — you'll get
> *"Only a single statement is supported at a time"* if you paste a whole
> multi-statement file at once. Specifically:
>
> - **`01_sensor_table.sql` has TWO `ALTER`s** — paste the first one, click
>   Run, wait for *Statement succeeded*, clear the editor, paste the second,
>   click Run again. (Or highlight one statement at a time in the editor and
>   Run; most workspace UIs honor that.)
> - **`03_alerts_table.sql` and `02_anomaly_detection.sql` are each a single
>   statement** — paste the whole file and Run once.
>
> Each `.sql` file has a header comment repeating this — open them and read
> the top before pasting.

> The file numbers don't dictate run order — they're just labels. The real
> constraints are: producer-runs-first → 01 (ALTER) → 03 (sink CREATE) → 02
> (INSERT). 01 and 03 are independent of each other; 02 depends on both.

> ⚠️ **If `03_alerts_table.sql` fails with `failed creating table: table
> already exists`** — that's because `setup/setup_confluent.sh` (run in
> step A.6) created the `equipment-alerts` Kafka topic, and Confluent Cloud
> Flink auto-mirrors every cluster topic as a raw `key BYTES / val BYTES`
> table in its catalog. Your typed `CREATE TABLE` collides with the auto-
> created one. Drop it first, then re-run 03:
>
> ```sql
> DROP TABLE `equipment-alerts`;
> ```
>
> The topic itself is empty at this point (Flink statement #2 hasn't run
> yet), so DROP TABLE is non-destructive — either it just removes Flink's
> catalog entry, or it removes the topic too and the subsequent CREATE
> recreates both topic + schema. Either way you end up at the right state.

> 📊 **What `02_anomaly_detection.sql` actually does, in plain English:**
> three stacked operations — **TUMBLE → ARIMA → filter**.
>
> 1. Chop the live `sensor-readings` stream into 10-second windows per
>    `(machine, sensor)`, take the **average** value per window.
> 2. Fit an **ARIMA(1, 1, 1)** model online per series; it needs 30 data
>    points (~5 min of producer runtime) to warm up before flagging anything.
> 3. Filter to rows where the model says "anomaly" **AND** the value is
>    >10% beyond the model's confidence bounds (noise reduction), and
>    INSERT them into `equipment-alerts`.
>
> Caveat: `anomaly_score` is currently the model's `forecast_value` (raw
> sensor units, e.g. ~72°C), not a normalized [0,1] score. The triage
> agent's severity thresholds (>0.9 = CRITICAL, etc.) therefore always
> hit CRITICAL. The pipeline is functional, but the severity gradient is
> broken — see the comment block in the SQL file for the one-line fix.

ARIMA needs ~30 windows (~5 minutes of data) before it starts flagging
anomalies, so you'll see the alerts topic stay empty for the first few
minutes — that's expected.

### C.3 — Trigger the triage flow

With the simulator running and statement #3 active, use the dashboard's
**Inject** button (sidebar of `$APP_URL`) to push a machine out-of-range.
Within ~30s (10 s tumble + ARIMA detection) a row lands in
`equipment-alerts`. The `bridge` CE app (running `orchestrate/alert_consumer.py`)
is subscribed to that topic with `group.id = orchestrate-bridge`. For each
alert it: looks up the assigned technician via investigator-api's
`/technician_for`, mints an IBM Cloud IAM bearer token from `WO_API_KEY`,
POSTs the alert to the triage agent's
`/v1/orchestrate/{WO_TRIAGE_AGENT_ID}/chat/completions`, and writes both the
alert and the agent response to the cross-container `agent_activity` log so
the dashboard's "Agent activity" panel can show the run.

## Run

- **DEMO 4** — `$APP_URL` — real Confluent Kafka, real Flink ML, real
  Postgres, real Orchestrate.
- **Admin panel** — `$APP_URL/Admin` — simulator start/stop, health checks.

## Rebuilding the historical bundle after editing the seed

The triage agent's `maintenance_history_lookup` tool reads from a SQLite
snapshot at `orchestrate/tools/history-bundle/maintenance.sqlite`. That
snapshot is **generated** from `setup/db/02_seed.sql` (the same seed Postgres
uses) by `orchestrate/tools/history-bundle/build.sh`. If you change the seed
— add a new incident, tweak a `root_cause`, etc. — the bundle won't
auto-update.

To refresh:
```bash
rm -f orchestrate/tools/history-bundle/maintenance.sqlite
./orchestrate/import.sh   # build.sh runs automatically when the .sqlite is missing
```

`build.sh` requires `sqlite3` on PATH. The Postgres-side data updates on the
next investigator-api redeploy (the schema + seed are baked into the image
via `/docker-entrypoint-initdb.d/`).

## If something breaks

- **`setup_confluent.sh` errors with "permission denied"** — your Kafka API
  key (A.3) is for the wrong cluster. Re-run `confluent api-key create
  --resource $CONFLUENT_CLUSTER_ID`.
- **Flink SQL `01_sensor_table.sql` fails with "table not found"** — the
  simulator hasn't published yet, so `sensor-readings` isn't in the Flink
  catalog. Open `$APP_URL/Admin`, click **Start stream**, wait ~10s, and
  retry. Verify with `curl -u $CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET
  $CONFLUENT_SCHEMA_REGISTRY_URL/subjects` — expect `sensor-readings-value`.
- **`02_anomaly_detection.sql` runs but no rows appear in `equipment-alerts`** —
  expected for the first ~30 windows; ARIMA needs `minTrainingSize: 30` data
  points (~5 min at 10s tumbles) before it flags anomalies. Keep the
  simulator running.
- **Kafka endpoints return errors after deploy** — confirm
  `CONFLUENT_BOOTSTRAP_SERVERS`, `CONFLUENT_API_KEY`, and
  `CONFLUENT_API_SECRET` are in `.env` *before* you ran
  `code-engine-deploy.sh`. If you added them later, re-run the deploy script
  to refresh `pm-app-secrets`.
- **Schema Registry 401 from the producer** — `CONFLUENT_SR_API_KEY` is for
  the Kafka cluster, not Schema Registry. SR keys must be created against the
  `lsrc-xxxxx` resource (step A.5).
- For a comprehensive list of diagnostic and recovery commands (CE logs,
  Confluent CLI, SR curl forms, Flink statement management, common error
  table), see [Troubleshooting](./trouble-shooting.md).
