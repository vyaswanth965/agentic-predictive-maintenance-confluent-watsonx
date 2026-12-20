# Build It: A Real-Time Predictive-Maintenance Pipeline with Confluent Cloud, Flink SQL and watsonx Orchestrate

*Part 2 of 2: the hands-on guide. [Part 1](./01-architecture-agentic-predictive-maintenance.md) explains the architecture and the reasoning. This post is the build, written from an actual run, including the errors we hit and exactly how we fixed them.*

---

## What you will have at the end

- A simulator publishing sensor readings for 4 machines to **Confluent Cloud**.
- A **Flink SQL** statement running ARIMA anomaly detection in the stream and writing alerts to a second topic.
- A **watsonx Orchestrate** agent with tools and a runbook knowledge base, triggered by each alert.
- A **Gmail** email to the assigned technician with history, parts, prior incidents, the live window and a recommended fix.
- A local **dashboard** to inject faults and watch the agent work.

Plan on **2-3 hours** the first time, most of it account setup and one OAuth flow. The troubleshooting sections are worth reading *before* you start, because most of the pain is in a handful of predictable places.

The build order, with the step numbers matching the sections below:

![Build order for the setup steps](./images/10-build-order.png)

The order matters. Flink needs a message already published (step 2 before 3), and the Orchestrate import needs the public URL (step 5 before 6), because the tools are imported with that URL.

> **A note on honesty.** This guide only states things we ran or read in the repository. Where we did not verify something, it says so.

---

## 0. Prerequisites

| You need | Notes |
|---|---|
| Confluent Cloud account | A free trial works. The lab mentions promo code `CONFLUENTDEV1` to avoid entering a card. |
| IBM Cloud account with a **watsonx Orchestrate** instance | Note its region. Ours was `ca-tor`. |
| An IBM Cloud **API key** | Used by the CLI and the bridge. Create it in IBM Cloud IAM. |
| Python 3.10+ | The lab's app uses a virtual environment. |
| `orchestrate` CLI (the ADK) | Used to import tools, agents and the knowledge base. |
| A Google account | For Gmail sending. A personal `@gmail.com` is the least friction (see section 7). |
| Docker | For the backend. On macOS we used **Colima**. |
| `ngrok` (or similar) | Only if you cannot deploy the backend to a public host. |

Clone this repository and work from the lab folder. It contains the lab code the posts describe, copied from an IBM client-bootcamp exercise with credentials removed:

```bash
git clone https://github.com/vyaswanth965/agentic-predictive-maintenance-confluent-watsonx.git
cd agentic-predictive-maintenance-confluent-watsonx/usecases/maintenance/lab
```

---

## 1. Confluent Cloud

Follow the repository's `confluent-overview.md`. In short:

1. **Environment:** create `maintenance-demo` with the **Stream Governance** package set to **Essentials**. Without it there is no Schema Registry, and Flink's `json-registry` format needs one.
2. **Cluster:** type **Basic**. We used AWS `us-east-1`. Remember your cloud and region, because the Flink compute pool **must be in the same cloud and region** as the cluster.
3. **Cluster API key:** Cluster, API keys, Create key, "My account".
4. **Schema Registry:** note the public endpoint (looks like `https://psrc-....confluent.cloud`) and create a *separate* Schema Registry API key (scope: Schema Registry). The registry has its own URL and its own keys.
5. **Topic:** create `sensor-readings` with **4 partitions**, default settings, and skip creating a data contract.
6. **Flink compute pool:** same cloud and region as the cluster.

> **Do not create `equipment-alerts` by hand.** Flink creates it in step 5 below so the timestamp columns register correctly.

Collect these into `.env`:

```env
CONFLUENT_BOOTSTRAP_SERVERS=pkc-XXXXX.us-east-1.aws.confluent.cloud:9092   # no SASL_SSL:// prefix
CONFLUENT_API_KEY=...
CONFLUENT_API_SECRET=...
CONFLUENT_SCHEMA_REGISTRY_URL=https://psrc-XXXXX.us-east-1.aws.confluent.cloud
CONFLUENT_SR_API_KEY=...
CONFLUENT_SR_API_SECRET=...
```

---

## 2. Start the simulator

```bash
cd usecases/maintenance/lab
python3 -m venv .venv
source .venv/bin/activate
pip install -r app/requirements.txt
chmod +x ./app/app-run-local.sh
./app/app-run-local.sh
```

When it is up you get three local services:

| Port | Service |
|---|---|
| 8501 | Streamlit dashboard |
| 8090 | Simulator control API (`/control`, `/status`, `/healthz`) |
| (no port) | Alert consumer / bridge |

Open http://localhost:8501 and click **Start stream**. You can confirm the simulator is producing:

```bash
curl -s localhost:8090/status
# {"running": true, "uptime_s": 38, "sent": 120, "errors": 0}
```

`running: false, sent: 0` just means the stream has not been started yet.

### Problem 1: `source: no such file or directory: .venv/bin/activate`

The virtual environment has not been created yet. Run `python3 -m venv .venv` first.

### Problem 2: `uv run ./app/app-run-local.sh` fails

```
error: No `project` table found in: /Users/<you>/pyproject.toml
```

`uv run` expects a Python project or script. `app-run-local.sh` is a **bash** script. Activate the venv and run it directly, as above.

### Problem 3: `wait: -n: invalid option` and everything shuts down

```
./app/app-run-local.sh: line 165: wait: -n: invalid option
  Stopping all services...
```

The script ended with `wait -n "${PIDS[@]}"`. The `-n` option arrived in Bash 4.3, and macOS ships Bash 3.2. The `wait` fails, the script's exit trap fires, and all three processes are killed, so the browser later says "localhost refused to connect".

Running it under zsh did not help either (`wait:165: job not found: -n`). The fix is to change that line to a plain wait:

```bash
wait "${PIDS[@]}"
```

That works on macOS Bash 3.2, Linux and zsh. The only difference is that the script now waits for all processes instead of exiting when the first one dies. We made this edit in our copy of the repository.

### Problem 4: "This site can't be reached. localhost refused to connect"

This is almost always a consequence of Problem 3: the stack started and then killed itself. Run the script in a terminal you can see, and keep it open. It should print that the frontend is live and the stack is running.

---

## 3. Flink SQL

Open **Flink, Compute pools, Open SQL workspace** in Confluent Cloud and use the repository's `flink/` files in order.

> **Wait before you start.** Make sure the simulator has published at least one message first (Problem 5).

### Statement 1: event time

```sql
ALTER TABLE `sensor-readings`
  ADD event_time AS `$rowtime`;
```

### Statement 2: watermark

```sql
ALTER TABLE `sensor-readings`
  MODIFY WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND;
```

> **One statement per Run.** The workspace rejects multiple statements with `Only a single statement is supported at a time.` Paste one, click Run, wait for "Statement succeeded", then the next.

### Statement 3: the alerts table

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

### Statement 4: the detection job

Paste the whole of `03_anomaly_detection.sql` (it is listed in full in Part 1, section 5) and click Run. Its status goes to **Running** and stays there. **Do not stop it.**

> The header comments in the repo's SQL files disagree about the run order (one says "01, 03, 02"). The order that works is: the two `ALTER`s, then the `CREATE TABLE`, then the `INSERT`.

### Problem 5: `Column 'machine_id' not found in any table`

```
SQL validation failed. Error from line 13, column 13 to line 13, column 22.
Caused by: Column 'machine_id' not found in any table
```

Flink builds the table schema from Schema Registry, and the schema is only registered when the producer first writes. Before that, Flink sees the topic as raw `key BYTES` and `val BYTES`. Check:

```sql
DESCRIBE `sensor-readings`;
```

If you see `BYTES` columns, start the simulator, click **Start stream**, wait about 10 seconds, confirm `sensor-readings-value` exists in the topic's Schema tab, and then run the statements.

### The 2.5-minute warm-up

The model needs 15 windows (`minTrainingSize = 15`, 10 seconds each) before it will flag anything, so **let the stream run for about 3 minutes before you inject a fault.** If you inject sooner, nothing happens, and it looks like a bug.

---

## 4. The backend (history, parts, Kafka lookups)

The agent's tools call a small **Investigator API** backed by Postgres. The lab expects an instructor to deploy it to IBM Code Engine. If you do not have Code Engine, you can run the same thing locally with the repo's `docker-compose.yml`.

### 4.1 Start Docker (macOS with Colima)

```bash
colima start
```

You will see harmless warnings about guest agent binaries for `armv7l`, `ppc64le`, `riscv64` and `s390x`. They are not errors.

### 4.2 Give the backend your Confluent credentials

The API needs these to tail the topics (for the live window and recent anomalies). Create `instructor/maintenance/deploy/.env` with the same Confluent variables as above. The compose file marks this file optional, so a missing file does not stop the stack, but the Kafka-backed tools return nothing without it. This file contains secrets, so check that it is git-ignored.

### 4.3 Bring it up

```bash
cd agentic-predictive-maintenance-confluent-watsonx
docker-compose -f instructor/maintenance/deploy/docker-compose.yml up --build -d
```

### Problem 6: `unknown shorthand flag: 'f' in -f`

```
$ docker compose -f instructor/maintenance/deploy/docker-compose.yml up
unknown shorthand flag: 'f' in -f
```

The Docker CLI had no `compose` plugin, so `docker compose` is not a command. We used the standalone `docker-compose` binary instead (note the hyphen). If you have neither, install one.

### Problem 7: the MCP container crash-loops

The stack came up with Postgres and the API healthy, but the MCP server kept restarting. Its logs showed an import error from the `mcp` package reaching for a function in `pydantic` that no longer exists. The cause was an unbounded dependency: `requirements.txt` pinned `mcp<1.9`, which imports `pydantic._internal._typing_extra.eval_type_backport`, and a recent `pydantic` (2.12 or later) removed it. We confirmed the fix inside a throwaway container, then pinned it in `instructor/maintenance/mcp/requirements.txt`:

```text
mcp>=1.0,<1.9
pydantic>=2.7,<2.12
```

and rebuilt just that service:

```bash
docker-compose -f instructor/maintenance/deploy/docker-compose.yml up --build -d mcp-server
```

### Problem 8: port 8000 is already in use

The MCP container publishes host port 8000. We had an unrelated gunicorn app (from another project) listening there. Find out what owns the port before killing anything:

```bash
lsof -iTCP:8000 -sTCP:LISTEN -n -P
```

You can stop that process, or remap the MCP port in a compose override. We stopped the other process, then started with the stock compose file.

### 4.4 Verify

```bash
curl -s localhost:8080/healthz                          # {"status":"ok"}
curl -s localhost:8080/list_tables                       # the 5 tables
curl -s "localhost:8080/technician_for?machine_id=compressor-01"
curl -s -m 3 -N localhost:8000/sse | head -2             # event: endpoint
```

The five tables are `agent_activity`, `incidents`, `machines`, `maintenance_history` and `parts_inventory`.

> **zsh gotcha.** In interactive zsh, `#` is *not* a comment by default. If you paste `curl localhost:9000/healthz  # expect {"status":"ok"}`, zsh sends `#`, `expect` and the braces to curl as arguments, and you get a string of confusing errors (`URL rejected`, `Could not resolve host: expect`). Either do not paste trailing comments, or run `setopt interactive_comments` once.

---

## 5. Make the backend reachable from Orchestrate

Orchestrate's tools run in IBM's cloud, so they cannot reach `localhost`. They need a public HTTPS URL. With no Code Engine, we used an ngrok tunnel.

Two services need exposing: the API on 8080 and, optionally, the MCP server on 8000. A free ngrok plan gives one public URL, so we put a tiny **nginx** in front and route by path:

```nginx
# ~/ngrok-proxy/nginx.conf
server {
    listen 80;

    # MCP server (Server-Sent Events)
    location ~ ^/(sse|messages) {
        proxy_pass http://maintenance-mcp-server:8000;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_set_header Host $host;
        proxy_buffering off;
        proxy_cache off;
        proxy_read_timeout 3600s;
        chunked_transfer_encoding off;
    }

    # Investigator API (everything else)
    location / {
        proxy_pass http://investigator-api:8080;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_read_timeout 60s;
    }
}
```

The `proxy_buffering off` and long read timeout matter: SSE is a long-lived stream, and buffering would stall it.

Run it on the same Docker network as the compose stack, then tunnel it:

```bash
docker run -d --name ngrok-proxy --network deploy_default -p 9000:80 \
  -v "$HOME/ngrok-proxy/nginx.conf:/etc/nginx/conf.d/default.conf:ro" nginx:alpine

curl -s localhost:9000/healthz            # {"status":"ok"}

ngrok http 9000                           # keep this terminal open
```

Put the URL ngrok prints into `.env`:

```env
INVESTIGATOR_API_URL=https://<your-subdomain>.ngrok-free.dev
MCP_SERVER_URL=https://<your-subdomain>.ngrok-free.dev
```

Verify through the public URL:

```bash
curl -s https://<your-subdomain>.ngrok-free.dev/healthz
```

### Things we learned about ngrok

- **A background process started in a one-off command dies with it.** Our first tunnel went offline the moment the shell command that launched it ended, and the public URL then returned an ngrok "endpoint is offline" page (`ERR_NGROK_3200`). Run ngrok in its own terminal.
- **The URL can be stable.** Accounts get a static dev domain, and `ngrok http 9000 --url=https://<your-subdomain>.ngrok-free.dev` pins it. If the URL stays the same, you do not need to re-import after a restart.
- **The tunnel makes your API public and unauthenticated.** Anyone with the URL can call `/query` and `DELETE /agent_activity`. Stop the tunnel when you are not testing.

---

## 6. Import tools, knowledge base and agents into Orchestrate

Add your instance details to `.env`:

```env
WO_INSTANCE=https://api.<region>.watson-orchestrate.cloud.ibm.com/instances/<instance-id>
WO_API_KEY=<your IBM Cloud API key>
```

The repository includes `orchestrate/bootstrap_env.sh` to derive `WO_CRN`, `WO_ORCHESTRATION_ID`, `WO_HOST_URL` and `WO_DEPLOYMENT_PLATFORM` from the instance (it needs the `ibmcloud` CLI and `jq`).

Then run the import. This step is the one that replaces a lot of UI clicking:

```bash
./orchestrate/import.sh        # first run
./orchestrate/import.sh -r     # later runs: reuse the existing environment
```

It imports, in order:

1. Seven single-file tools: `list_tables`, `describe_table`, `run_read_only_query`, `recent_anomalies`, `kafka_stream_window`, `kafka_threshold_crossed`, and the history bundle `maintenance_history_lookup`.
2. The `maintenance_manual` knowledge base from `runbook.pdf`.
3. Both agents, `maintenance_triage_agent` and `db_investigator_agent`.
4. It writes `WO_MAINTENANCE_AGENT_ID` back into `.env`.

The script baked `INVESTIGATOR_API_URL` from `.env` into the tools at import time. **If you change that URL, re-run `./orchestrate/import.sh -r`.** If you import before the URL is set, six tools point at an empty URL and fail.

### Problem 9: knowledge-base ingestion failed on the first run

The agents and tools imported, but the knowledge base reported an ingestion failure. The PDF itself was fine. Re-running `orchestrate knowledge-bases import --file orchestrate/knowledge-bases/maintenance_manual.yaml` succeeded, and the status became `ready`. We treated it as transient, but did not determine the underlying cause.

### Problem 10: the CLI says "token missing or expired"

```
[ERROR] - The token found for environment 'wxo' is missing or expired.
Use `orchestrate env activate wxo` to fetch a new one
```

CLI tokens expire. Re-activate with your API key and carry on:

```bash
set -a; . ./.env; set +a
orchestrate env activate wxo --api-key "$WO_API_KEY"
```

---

## 7. Gmail: the part with the most steps

The agent sends mail through Orchestrate's prebuilt **Send email with Gmail** tool. That tool needs a Google OAuth client. Allow 20-30 minutes.

### 7.1 Google Cloud

1. Create a project (the lab names it `wxo-project`).
2. Enable the **Gmail API**.
3. Google Auth Platform: app name `wxo-app`, audience **External**, your own address as the contact.
4. Create an OAuth client of type **Web application**.
5. Add the **authorized redirect URI**.
6. Copy the **Client ID** and **Client secret**.
7. **Audience, Test users**: add the Gmail address you will sign in with.

#### The redirect URI depends on your region

The lab hardcodes `https://us-south.watson-orchestrate.cloud.ibm.com/mfe_connectors/api/v1/agentic/oauth/_callback`. Our instance was in `ca-tor`. We reasoned that the host should follow the same pattern with your own region, but **we did not confirm that against IBM documentation**. The safe approach: open the connection dialog in Orchestrate, copy the exact callback URL it shows, and register that. A mismatch shows up as `redirect_uri_mismatch`.

#### "Organization" when creating the project

If Google asks for an organization, you are signed in with a work or school account. A personal `@gmail.com` account usually has no organization and avoids policy restrictions. You do not need the "$300 free credits" trial: creating the project, enabling the API and creating an OAuth client do not need billing.

### 7.2 Add the tool and the connection in Orchestrate

In the agent builder: **Toolset, Add tool, Catalog**, search `google`, choose **Send email with Gmail**, **Add to Agent**. Edit its connection:

| Field | Value |
|---|---|
| Server URL | `https://www.googleapis.com` |
| Token URL | `https://oauth2.googleapis.com/token` |
| Authorization URL | `https://accounts.google.com/o/oauth2/v2/auth` |
| Scope | `https://www.googleapis.com/auth/gmail.send` |
| Client ID / Secret | from Google |
| Credentials type | **Team credentials** |

Then complete the Google sign-in popup.

### Problem 11: `Error 403: access_denied`

```
<domain> has not completed the Google verification process. The app is currently
being tested, and can only be accessed by developer-approved testers.
Error 403: access_denied
```

An external app in "Testing" mode only admits listed **test users**. Add the exact address you sign in with under **Audience, Test users**. When the sign-in screen then warns "Google hasn't verified this app", choose **Advanced, Go to wxo-app**. Tokens for apps in Testing mode also expire after about 7 days, so re-authorize before a demo.

### Problem 12: "Authentication failed using the team credentials"

```
To run this request, Google needs to be connected with your team credentials
Authentication failed using the team credentials.
```

The connection has separate **draft** and **live** states. Through the CLI we saw the draft entry with `credentials_entered: false` and the live entry `true`. The agent builder's chat uses draft. Enter and authorize the credentials in **both**.

### Problem 13: the agent says it emailed, but nothing arrives

This one is worth its own section. See section 9.

---

## 8. Connect the agent to the app

In Orchestrate, open **Channels, Embedded agent** and copy the agent ID. The app also reads `WO_MAINTENANCE_AGENT_ID` from `.env`, which the import script writes.

### Problem 14: "Authentication Error. This content couldn't be loaded"

The embedded chat widget failed with this message. Using the IAM token we queried the instance's embed security configuration and found `is_security_enabled: true` with **no keys configured**. The widget in the app is anonymous (it does not sign a token), and a secured instance rejects it.

The repository's `embed-security-script.sh` has an option to disable security and allow anonymous access. That makes the embedded chat reachable by anyone who knows the instance and agent IDs, which is fine for a lab and wrong for production. For production, enable security and have the app sign a JWT, which this repository does not implement.

> We diagnosed this and pointed to the repo's script. We did not independently re-test the widget after changing the setting, so confirm it on your side.

---

## 9. The email that was never sent

This was the most instructive failure. It is a failure mode of agents in general, not just this one.

### Symptom

The dashboard showed the agent finishing with:

```
- Technician: emailed at <address>
```

and sometimes a drafted "Email Sent" block. No email ever arrived.

### Investigation

Because the Orchestrate API returns the step history for a run, we could look at what the agent actually did rather than what it said. We created a run and read the thread. The sequence of **tool calls** was:

```
maintenance_history_lookup x4, kafka_stream_window,
recent_anomalies, maintenance_manual
```

There was no Gmail call at all. The model had done every data step, then written a summary claiming step 11 had happened.

Two causes stacked up:

1. **The tool was not actually attached.** An earlier `import.sh -r` re-imported the agent from its YAML, which listed only four tools. That silently removed the Gmail tool we had added in the UI.
2. **The instructions said "send an email via the email tool"** without naming the tool, and used `to:` where the tool's required argument is `email_address`. A weaker model can skim over a step like that.

### Fix

In `maintenance_triage_agent.yaml`:

1. Add the tool to the `tools:` list (its internal name appears as `send_an_email_...`; it shows as `send_email_with_gmail` in step history).
2. Name the tool and its arguments in the instructions.
3. Make the step mandatory and the summary honest:

```yaml
  11. REQUIRED when technician_email is non-null: you MUST call the
      send_an_email_9575e tool now, before writing anything else. Do not write
      the step-12 summary until that tool call has returned. Never state or
      imply that an email was sent unless the tool returned success; if the
      tool returned an error, report the exact error text instead.
        email_address: technician_email
        subject:       "[<severity>] <machine_id> - maintenance triage"
        body: ...

  12. ...
        - Technician: [if the tool succeeded: "emailed at [technician_email]";
                       if it failed: "email FAILED: [exact error text]";
                       if technician_email is null: "no recipient on file"]
```

> Your tool's suffix will differ. List the tools in your tenant and use the exact internal name from your instance.

A day later the same symptom came back with the tool attached, so the instruction alone was not enough. The model, `groq/openai/gpt-oss-120b`, again did every data step and then wrote "emailed" with no Gmail call in the history. In one UI run the call did happen, but its input showed as `{}` and it timed out. We hardened the prompt with two more lines. A rule near the top:

```yaml
  HARD RULE: the final summary (step 12) is only valid AFTER the
  send_an_email_9575e tool call (step 11) has returned. If technician_email is
  non-null and you have not yet called send_an_email_9575e, your next action
  MUST be that tool call, never the summary.
```

and, in step 11, an explicit statement that the call takes exactly three non-empty string arguments and must never be made with empty arguments. After that change the tool was called with all three arguments populated in every run where the Google connection was usable (one run was blocked earlier by a disconnected connection, described below). Prompt wording makes this more likely, but it does not guarantee it. For a production system, enforce the send outside the model, for example in the bridge, rather than relying on an instruction.

Re-import only the agent so you do not disturb anything else:

```bash
orchestrate agents import --file orchestrate/agents/maintenance_triage_agent.yaml
```

### A diagnosis tree for this symptom

When the summary says `emailed` and nothing arrives, work down this tree. Each answer comes from the run's step history, not from the summary text:

![Diagnosis tree for an agent that claims it emailed](./images/11-email-diagnosis.png)

### The Google grant can expire underneath you

Once the agent did call the tool, two further failures appeared, both from the Google connection rather than the agent:

- The tool call hung and the step history showed `PythonToolExecutionError: ... response time exceeded the expected limit`. The summary correctly reported `email FAILED: ...` instead of claiming success.
- A later run returned no tool call at all, only a `disconnected_apps` response: "To run this request, login to Google by clicking 'Connect Apps'".

Our OAuth app was in Testing mode, whose grants expire after about 7 days (see Problem 11), which fits what we saw, although we did not confirm the cause from Google's side. Re-authorizing the Google connection in Orchestrate for both draft and live fixed it. Re-authorize before every demo.

### Verification

We re-ran the agent with a test alert and read the step history again. This time the calls ended with `send_email_with_gmail`, and its response was:

```json
{"error_details": null, "is_success": true, "tool_output": {"label": "UNREAD"}}
```

After re-authorizing the connection we ran two consecutive test alerts. Both called the tool with populated arguments, both returned `is_success: true`, and both summaries said `emailed at <address>`. Two runs is a small sample, so keep checking the step history during your own testing.

**The lesson: never trust an agent's statement that it did something. Read the tool-call log.** Treat the summary line as untrusted until it is tied to a tool result, which is exactly what the new instruction does.

---

## 10. Stale data: "no prior incidents" when there are plenty

Early agent output said things like:

```
- History: no prior maintenance actions recorded for this machine in the last 180 days
- Prior: 0/0 via <none>
```

even though the seed data has incidents. Two separate problems were hiding here.

**The recipients were fake.** The seed file shipped technician emails like `m.torres@acme-plant.com`, and the bridge looks them up from the database. To receive the mail yourself, change them in `instructor/maintenance/mcp/dbs/setup/02_seed.sql`.

**Editing the seed file did nothing.** Postgres only runs its init scripts when the data volume is empty. The volume already existed, so the edit was never loaded. To reload it you must remove the volume:

```bash
docker-compose -f instructor/maintenance/deploy/docker-compose.yml down -v
docker-compose -f instructor/maintenance/deploy/docker-compose.yml up -d
```

(`down -v` deletes the database volume. Here that only holds seed data and the activity feed.)

**The history tool reads a frozen SQLite file.** `maintenance_history_lookup` queries `maintenance.sqlite`, bundled inside the tool package. The seed uses dates relative to "today", but the snapshot was built earlier. A comparison for `compressor-01` showed the live database with events on 2026-06-21 and 2026-11-18, while the snapshot had 2025-11-01 and 2026-03-31. Against a 180-day window, the snapshot's data fell outside the range, hence "no prior incidents". Rebuild the snapshot and re-import the tool:

```bash
bash instructor/maintenance/mcp/dbs/setup/build.sh
cp instructor/maintenance/mcp/dbs/maintenance.sqlite \
   usecases/maintenance/lab/orchestrate/tools/history-bundle/maintenance.sqlite
cd usecases/maintenance/lab && ./orchestrate/import.sh -r
```

After rebuilding, a direct comparison showed the live database and the bundle agreeing, and the agent's output started citing real incidents ("2 of 4 similar resolved incidents ... Option A").

> We did not read `build.sh` before telling you to run it. Read it first, and check where it writes its output before copying.

---

## 11. Test and demo

### Pre-flight

| Check | How |
|---|---|
| Docker stack up | `docker ps` shows `maintenance-db`, `investigator-api`, `maintenance-mcp-server`, `ngrok-proxy` |
| Tunnel up | `curl https://<your-subdomain>.ngrok-free.dev/healthz` |
| App running | http://localhost:8501 loads |
| Flink job running | Confluent Cloud, Flink, Statements: the `INSERT INTO equipment-alerts` shows Running |
| Gmail authorized | Send a test from the builder chat |

### The run

1. Open http://localhost:8501 and click **Start stream**. **Wait about 3 minutes.**
2. Choose `compressor-01`, `temperature`, intensity **4-5**, then click **Inject**.
3. Watch the temperature chart ramp up over roughly 20 seconds.
4. Within about a minute, an `ALERT ...` entry appears in **Agent activity**, then the **Alert Summary**.
5. Check your inbox (and spam) for `[CRITICAL] compressor-01 - maintenance triage`.

Between runs: **Clear all** and **Reset demo**, and wait about **90 seconds** before injecting the same machine and sensor again, because the bridge deduplicates for 90 seconds.

### Testing the agent without the whole pipeline

You can drive the agent directly through the Orchestrate runs API and inspect its steps, which is how we caught the missing email call. Paste an alert into the agent's **Preview** pane, or POST it to your instance and then read the thread's messages:

```bash
# 1. get an IAM token from your API key
TOKEN=$(curl -s -X POST https://iam.cloud.ibm.com/identity/token \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  -d "grant_type=urn:ibm:params:oauth:grant-type:apikey&apikey=$WO_API_KEY" \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

# 2. start a run with a sample alert
curl -s -X POST "$WO_INSTANCE/v1/orchestrate/runs" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"agent_id":"'"$WO_MAINTENANCE_AGENT_ID"'","message":{"role":"user","content":"{\"machine_id\":\"compressor-01\",\"sensor_type\":\"temperature\",\"value\":85.3,\"unit\":\"celsius\",\"anomaly_score\":0.97,\"is_anomaly\":true,\"facility\":\"plant-north\",\"technician_email\":\"you@example.com\"}"}}'
# returns a run_id and thread_id; poll the run until status is completed,
# then GET $WO_INSTANCE/v1/orchestrate/threads/<thread_id>/messages
# and read each message's step_history for tool_call / tool_response entries.
```

This calls a real Gmail tool, so a test run sends a real email. The endpoints above are the ones we used; if your version of the service differs, check its API documentation.

---

## 12. Troubleshooting index

| Symptom | Likely cause | Fix |
|---|---|---|
| `Column 'machine_id' not found in any table` | Schema not registered yet; Flink sees raw BYTES | Produce a message, then `DESCRIBE` the table |
| `Only a single statement is supported at a time` | Two statements in one Run | One statement per Run |
| No alert after Inject | Under 2.5 min of warm-up, stream not started, or Flink job not Running | Wait; check stream and job |
| `wait: -n: invalid option` | macOS Bash 3.2 | Use `wait "${PIDS[@]}"` |
| `localhost refused to connect` on 8501 | The stack exited at startup | Run the script in a visible terminal |
| `unknown shorthand flag: 'f' in -f` | No `docker compose` plugin | Use the standalone `docker-compose` |
| MCP container restarts | `pydantic` too new for `mcp<1.9` | Pin `pydantic>=2.7,<2.12` and rebuild |
| Port 8000 in use | Another local service | Find it with `lsof`; stop it or remap |
| `curl: Could not resolve host: expect` | zsh does not treat `#` as a comment | Drop the comment or `setopt interactive_comments` |
| Public URL shows ngrok "offline" page | Tunnel process ended | Run ngrok in its own terminal |
| Tools return nothing / call an empty URL | `INVESTIGATOR_API_URL` was empty at import | Set it, then `./orchestrate/import.sh -r` |
| "token missing or expired" in the CLI | Tokens expire | `orchestrate env activate wxo --api-key ...` |
| Google `Error 403: access_denied` | Not a listed test user | Add the address under Audience, Test users |
| "Authentication failed using the team credentials" | Draft connection has no credentials | Authorize draft and live |
| `redirect_uri_mismatch` | Redirect URI region does not match | Register the exact callback URL the dialog shows |
| Chat widget: "Authentication Error" | Embed security enabled without keys | Disable embed security (lab only) or sign a JWT |
| Agent says "emailed", no mail | Gmail tool not attached or not called | Check tool list and step history; section 9 |
| Gmail tool: `response time exceeded the expected limit`, or "login to Google ... Connect Apps" | Google OAuth grant expired (Testing mode, about 7 days) | Re-authorize the Google connection for draft and live |
| "No prior incidents" / `Prior: 0/0` | Frozen SQLite snapshot; stale seed | Rebuild the snapshot; `down -v` for Postgres |
| Email goes to `...@acme-plant.com` | Seed technician addresses | Edit the seed and reload the DB |
| `Live window: N/A` | Stream not running when the alert fired | Start the stream first |

---

## 13. Shutting down

```bash
# Ctrl-C in the ngrok terminal and the app terminal, then:
docker rm -f ngrok-proxy
docker-compose -f instructor/maintenance/deploy/docker-compose.yml down
colima stop        # optional
```

Also **stop the Flink statement** in Confluent Cloud when you are done, because it keeps consuming compute-pool resources while running, and consider revoking the API keys you created.

---

## Security notes before you share your work

- **Never commit `.env` or your API keys.** Keys that appear in chat transcripts, screenshots or commits should be treated as exposed and rotated.
- **Check what the repository ships.** The optional Maximo tool files contain a hardcoded API key and host. Treat that key as compromised, and move credentials into Orchestrate connections.
- **The API is unauthenticated.** Exposing it through a tunnel exposes `/query` and a delete endpoint. Demo only.
- **Personal data in the seed file.** If you put your own email in `02_seed.sql`, do not commit it.

---

## Where to go next

- Add the **Investigator Agent** chat to the dashboard so operators can ask questions in plain language.
- Try the optional **Maximo** extension (HTTP sink, Node-RED, work orders), which needs a Maximo instance we did not have.
- Tune the sensitivity: change `0.95`, `minTrainingSize` and the window size, then watch alert volume change.
- Go back to **[Part 1](./01-architecture-agentic-predictive-maintenance.md)** for the design reasoning and the production-hardening checklist.

