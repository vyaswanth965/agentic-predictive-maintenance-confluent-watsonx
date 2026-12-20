# Troubleshooting & Helpful Commands

A quick-reference of every command worth knowing when something looks wrong
(or you just want to verify a piece of the pipeline is alive). Assumes you've
run `source .env` so `$APP_URL`, `$SIMULATOR_CONTROL_URL`, `$INVESTIGATOR_API_URL`,
`$CONFLUENT_*`, and `$WO_*` are exported.

Sections:
- [Code Engine apps](#code-engine-apps)
- [Confluent — Kafka, Schema Registry, Flink](#confluent--kafka-schema-registry-flink)
- [Simulator HTTP control plane](#simulator-http-control-plane)
- [Investigator API](#investigator-api)
- [Dashboard URLs](#dashboard-urls)
- [Common diagnostic recipes](#common-diagnostic-recipes)
- [Common errors and what they mean](#common-errors-and-what-they-mean)

---

## Code Engine apps

The four apps are: `investigator-api`, `app`, `simulator`, `bridge`.

### Logs

```bash
# Last N lines (one-shot):
ibmcloud ce app logs --name simulator | tail -30

# Follow live (Ctrl-C to stop):
ibmcloud ce app logs --name simulator -f

# All four at once (one terminal each, parallel):
ibmcloud ce app logs --name investigator-api -f
ibmcloud ce app logs --name app -f
ibmcloud ce app logs --name simulator -f
ibmcloud ce app logs --name bridge -f
```

### App status / introspection

```bash
# List all apps in this CE project:
ibmcloud ce app list

# Detailed status (image, scale, secrets, env vars, revisions):
ibmcloud ce app get --name simulator

# JSON output (parseable):
ibmcloud ce app get --name simulator --output json | jq

# Revisions (each redeploy = new revision):
ibmcloud ce revision list --app simulator
```

### Restart / scale

```bash
# Scale-to-zero (cheapest pause, ~10s cold-start to resume):
ibmcloud ce app update --name simulator --min-scale 0

# Scale back up:
ibmcloud ce app update --name simulator --min-scale 1

# Force-recycle the running container (without changing config):
ibmcloud ce app update --name simulator --min-scale 0 && \
    sleep 5 && \
    ibmcloud ce app update --name simulator --min-scale 1
```

### Refresh secrets after a `.env` change

```bash
# Re-runs the deploy script — refreshes pm-app-secrets and bounces affected apps.
./deploy/code-engine-deploy.sh
```

### Inspect / delete secrets

```bash
# View the names (doesn't show values — those are server-side):
ibmcloud ce secret get --name pm-app-secrets
ibmcloud ce secret get --name pm-cr-secret

# List all secrets:
ibmcloud ce secret list
```

### Delete apps (full teardown)

```bash
# Single app:
ibmcloud ce app delete --name simulator --force

# All four (re-deploy with code-engine-deploy.sh after):
for a in investigator-api app simulator bridge; do
    ibmcloud ce app delete --name "$a" --force
done
```

---

## Confluent — Kafka, Schema Registry, Flink

### Topics

```bash
# List all topics (incl. ones from other tenants):
confluent kafka topic list

# Describe a topic (partitions, replication, configs):
confluent kafka topic describe sensor-readings

# Tail (consume) a topic — most useful for verifying data is flowing.
# Both demo topics use Schema Registry framing (1 magic byte + 4-byte schema
# ID + payload), so `--value-format json` will fail with "unknown value
# schema format". Use `jsonschema` and pass SR creds:
confluent kafka topic consume sensor-readings \
    --max-messages 5 --value-format jsonschema \
    --api-key "$CONFLUENT_API_KEY" --api-secret "$CONFLUENT_API_SECRET" \
    --schema-registry-endpoint "$CONFLUENT_SCHEMA_REGISTRY_URL" \
    --schema-registry-api-key "$CONFLUENT_SR_API_KEY" \
    --schema-registry-api-secret "$CONFLUENT_SR_API_SECRET"

confluent kafka topic consume equipment-alerts \
    --from-beginning --value-format jsonschema \
    --api-key "$CONFLUENT_API_KEY" --api-secret "$CONFLUENT_API_SECRET" \
    --schema-registry-endpoint "$CONFLUENT_SCHEMA_REGISTRY_URL" \
    --schema-registry-api-key "$CONFLUENT_SR_API_KEY" \
    --schema-registry-api-secret "$CONFLUENT_SR_API_SECRET"

# Or quick raw-bytes peek (just to verify ANY data is in the topic):
confluent kafka topic consume equipment-alerts --from-beginning --value-format string
```

> Sample successful output from the `equipment-alerts` consume (one alert
> from a `compressor-02 vibration` injection):
>
> ```
> Starting Kafka Consumer. Use Ctrl-C to exit.
> {"anomaly_score":2.45,"detected_at":1777544167886,"event_time":1777558559999,"facility":"plant-north","is_anomaly":true,"machine_id":"compressor-02","sensor_type":"vibration","unit":"mm/s","value":4.7883}
> ```
>
> The `anomaly_score` here is the model's `forecast_value` (raw mm/s), so
> the triage agent sees it as 2.45 and applies the `>0.9 = CRITICAL`
> threshold. The pipeline works; the score is just unnormalized (see
> `flink/02_anomaly_detection.sql` header comment for the one-line fix).

> **First-time CLI gotcha**: if `consume` errors with `no API key selected
> for resource lkc-XXXXX`, the CLI hasn't been told which key to use locally
> (it stores selected keys per-resource in its own config, separate from
> `.env`). Reuse your existing `.env` key:
>
> ```bash
> confluent api-key store "$CONFLUENT_API_KEY" "$CONFLUENT_API_SECRET" \
>     --resource "$CONFLUENT_CLUSTER_ID" --force
> confluent api-key use "$CONFLUENT_API_KEY" --resource "$CONFLUENT_CLUSTER_ID"
> ```
>
> Or pass the key inline on one command: `confluent kafka topic consume
> equipment-alerts --api-key "$CONFLUENT_API_KEY" --api-secret
> "$CONFLUENT_API_SECRET" --from-beginning --value-format json`.

### Schema Registry

```bash
# List all subjects in your SR cluster:
curl -u "$CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET" \
    "$CONFLUENT_SCHEMA_REGISTRY_URL/subjects" | jq

# Fetch the latest version of a subject's schema:
curl -u "$CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET" \
    "$CONFLUENT_SCHEMA_REGISTRY_URL/subjects/sensor-readings-value/versions/latest" | jq

# Test SR write permission (returns a schema ID on success, 403 on denied):
curl -u "$CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET" \
    -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    -d '{"schema":"{\"type\":\"object\"}","schemaType":"JSON"}' \
    "$CONFLUENT_SCHEMA_REGISTRY_URL/subjects/permission-test/versions"

# Cleanup the test subject afterwards:
curl -u "$CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET" \
    -X DELETE "$CONFLUENT_SCHEMA_REGISTRY_URL/subjects/permission-test"
```

### Cluster + SR cluster details

```bash
# Kafka cluster details (Endpoint = bootstrap server, strip SASL_SSL://):
confluent kafka cluster describe "$CONFLUENT_CLUSTER_ID"

# Schema Registry cluster details (look for `Cluster` field for lsrc-id):
confluent schema-registry cluster describe

# Just the SR cluster ID:
confluent schema-registry cluster describe -o json | jq -r '.cluster'
```

### Flink

```bash
# List compute pools:
confluent flink compute-pool list

# Describe a pool:
confluent flink compute-pool describe lfcp-XXXXX

# Set the region context once (Flink commands need cloud + region):
confluent flink region use --cloud GCP --region us-east1

# List ALL statements (often huge — includes every prior workspace run):
confluent flink statement list --cloud GCP --region us-east1

# Filter to actively-running ones (what you usually want):
confluent flink statement list --status RUNNING --cloud GCP --region us-east1

# Just the names of running statements (scriptable):
confluent flink statement list --cloud GCP --region us-east1 -o json | \
    jq -r '.[] | select(.status == "RUNNING") | .name'

# Stop a single statement:
confluent flink statement stop <statement-name> --cloud GCP --region us-east1

# Stop everything that's running (cost-saving cleanup):
for s in $(confluent flink statement list --cloud GCP --region us-east1 -o json | \
           jq -r '.[] | select(.status == "RUNNING") | .name'); do
    confluent flink statement stop "$s" --cloud GCP --region us-east1
done

> **Substitute `--cloud GCP --region us-east1` with whatever your compute
> pool actually lives in.** The values above happen to match this demo's
> setup; yours may differ. Find them with:
>
> ```bash
> confluent flink compute-pool list
> ```
>
> The `Cloud` and `Region` columns of the row matching your pool are what
> you want. If you ran `confluent flink region use --cloud ... --region ...`
> at the top of this section, you can omit the flags from subsequent
> commands — they'll default to the region context.
```

### RBAC role bindings

```bash
# Your roles (org-level only):
confluent iam rbac role-binding list --principal User:u-12gm7wj

# Including env-scoped:
confluent iam rbac role-binding list --principal User:u-12gm7wj --environment "$CONFLUENT_ENVIRONMENT_ID"

# What an admin needs to grant for SR subject writes:
# (DataSteward at env scope OR DeveloperManage/ResourceOwner with --resource "Subject:*")
confluent iam rbac role-binding create \
    --principal User:u-XXXXX \
    --role DataSteward \
    --environment "$CONFLUENT_ENVIRONMENT_ID"
```

### API keys

```bash
# List your API keys (Owner column shows User:u-XXX or User:sa-XXX):
confluent api-key list

# Filter to a resource:
confluent api-key list --resource "$CONFLUENT_CLUSTER_ID"

# Create a new key (output prints key + secret ONCE — copy immediately):
confluent api-key create --resource "$CONFLUENT_CLUSTER_ID" --description "demo"
```

---

## Simulator HTTP control plane

The deployed `simulator` exposes a tiny HTTP server on its public CE URL.

```bash
# Status (running flag, readings sent, uptime):
curl "$SIMULATOR_CONTROL_URL/status" | jq

# Start the producer thread:
curl -X POST -H "Content-Type: application/json" \
    -d '{"action":"start"}' "$SIMULATOR_CONTROL_URL/control"

# Stop the producer thread:
curl -X POST -H "Content-Type: application/json" \
    -d '{"action":"stop"}' "$SIMULATOR_CONTROL_URL/control"

# Health (CE keeps the container alive based on this):
curl "$SIMULATOR_CONTROL_URL/healthz"
```

The Admin page (`$APP_URL/Admin`) does the same thing via UI buttons.

---

## Investigator API

```bash
# Health (200 = Postgres reachable):
curl "$INVESTIGATOR_API_URL/healthz"

# List tables:
curl "$INVESTIGATOR_API_URL/list_tables" | jq

# Describe a table:
curl "$INVESTIGATOR_API_URL/describe_table?name=incidents" | jq

# Read recent agent activity (what the dashboard's right panel shows):
curl "$INVESTIGATOR_API_URL/agent_activity?limit=10" | jq

# Recent anomalies (Kafka tail of equipment-alerts):
curl "$INVESTIGATOR_API_URL/recent_anomalies?hours=24" | jq

# Live sensor window (Kafka tail of sensor-readings):
curl "$INVESTIGATOR_API_URL/stream_window?machine_id=pump-03&window_seconds=10" | jq

# Technician lookup for a machine:
curl "$INVESTIGATOR_API_URL/technician_for?machine_id=pump-03" | jq

# Run an ad-hoc SELECT:
curl -X POST "$INVESTIGATOR_API_URL/query" \
    -H "Content-Type: application/json" \
    -d '{"sql":"SELECT machine_id, severity, root_cause FROM incidents WHERE resolved_at IS NOT NULL ORDER BY started_at DESC LIMIT 5"}' | jq
```

---

## Dashboard URLs

```bash
echo "Dashboard:    $APP_URL"
echo "Admin panel:  $APP_URL/Admin"
```

---

## Common diagnostic recipes

### "Is the simulator publishing?"

```bash
# Three-way check:
curl "$SIMULATOR_CONTROL_URL/status" | jq    # running=true? sent>0?
curl -u "$CONFLUENT_SR_API_KEY:$CONFLUENT_SR_API_SECRET" \
    "$CONFLUENT_SCHEMA_REGISTRY_URL/subjects" | jq   # sensor-readings-value present?
confluent kafka topic consume sensor-readings --max-messages 1 --value-format json
```

### "Is Flink emitting anomalies?"

```bash
# Tail the alerts topic — message = pipeline working:
confluent kafka topic consume equipment-alerts --from-beginning --value-format json --max-messages 1

# Or via investigator-api (also a Kafka tail under the hood):
curl "$INVESTIGATOR_API_URL/recent_anomalies?hours=1" | jq
```

### "Is the bridge firing the triage agent?"

```bash
# Tail the bridge logs while injecting:
ibmcloud ce app logs --name bridge -f

# Then click Inject in the dashboard sidebar; you should see produce/POST activity.
# Verify the activity table grew:
curl "$INVESTIGATOR_API_URL/agent_activity?limit=5" | jq
```

### "What's actually in `pm-app-secrets`?"

You can't read CE secret values directly via CLI (they're write-only post-creation), but you can see what keys are set by inspecting an app's env binding:

```bash
ibmcloud ce app get --name simulator --output json | \
    jq '.spec.template.containers[].env'
```

The `secretKeyRef` entries show which secret keys are mapped to env vars in the running container.

### "Verify .env has no leftover placeholders"

```bash
grep -n -E "xxxxx|your-confluent|your-sr|your-instance-id" .env
# expected: no output
```

---

## Common errors and what they mean

| Error message | Where you'll see it | Cause | Fix |
|---|---|---|---|
| `Failed to resolve 'pkc-xxxxx...'` | simulator log | `CONFLUENT_BOOTSTRAP_SERVERS` is the placeholder | `confluent kafka cluster describe`, copy real Endpoint, replace in `.env`, re-run `code-engine-deploy.sh` |
| `User is denied operation Write on Subject` (403, SR code 40301) | simulator log | SR API key's principal lacks `DataSteward` / `DeveloperManage` / `ResourceOwner` | Have an admin grant the role at env scope (see RBAC section above) |
| `unknown command "#"` or `command not found: --save` | terminal (zsh) | zsh's `interactive_comments` is off | `setopt interactive_comments` (or add to `~/.zshrc`) |
| `Only a single statement is supported at a time` | Flink workspace | Multi-statement SQL pasted at once | Paste statements one at a time (typical case: `01_sensor_table.sql` has two ALTERs) |
| `Invalid expression for computed column 'event_time'` | Flink workspace, statement 01 | The Kafka topic has no schema in SR yet — Flink sees `key BYTES / val BYTES` | Start the simulator (Admin page), wait ~10s, re-run `DESCRIBE` to confirm typed columns appeared, then retry 01 |
| `failed creating table: table already exists` | Flink workspace, statement 03 | Confluent Cloud Flink auto-created a stub table from the pre-existing topic | `DROP TABLE \`equipment-alerts\`;` then re-run 03 |
| `Different number of columns` (10 vs 9) | Flink workspace, statement 02 | The SELECT projects `key` but the sink table doesn't declare one | Drop the `CAST(NULL AS BYTES) AS \`key\`,` line from the final SELECT (already fixed in repo) |
| `Action(... operation='Alter' on SecurityMetadata) not permitted` | Confluent CLI | Trying to grant a role binding without `OrganizationAdmin` / `EnvironmentAdmin` | Ask someone who has it; `AccountAdmin` does not include role-binding management |
| `permission-test` curl returns `403` | terminal | SR write role hasn't propagated yet | Verify the role binding shows up via `role-binding list --principal ... --environment ...` |
| Triage agent fires but emails nothing | bridge log + agent activity | Orchestrate's email tool not attached to the triage agent | Open the Orchestrate agent builder UI, attach the email tool, save |
| Chat panel widget is blank | dashboard | Embed security wasn't disabled | Re-run `./orchestrate/embed-security-script.sh`, pick option 3 |
| `Schema registry error: 401` | simulator log | `CONFLUENT_SR_API_KEY` is for the Kafka cluster (`lkc-...`), not SR (`lsrc-...`) | Recreate the SR API key with `--resource <lsrc-id>` |
| `Error: unknown value schema format` | `confluent kafka topic consume` CLI | `--value-format json` was used but topic is SR-framed (`json-registry`) | Use `--value-format jsonschema` and pass `--schema-registry-endpoint` + `--schema-registry-api-key` + `--schema-registry-api-secret`. Or `--value-format string` for raw-bytes peek. |
| Dashboard charts are stale but simulator `sent` is increasing | dashboard | `SIMULATOR_CONTROL_URL` is missing/stale or `/recent_readings` is unreachable | Check `$APP_URL/Admin`, verify simulator health, then redeploy so the app receives the current `SIMULATOR_CONTROL_URL` |
| Dashboard alert count is stale but Agent activity panel is on time | dashboard | `BRIDGE_URL` is missing/stale or `/recent_alerts` is unreachable | Check `$APP_URL/Admin`, verify bridge health, then redeploy so the app receives the current `BRIDGE_URL` |

---

## Last-resort: full teardown + redeploy

If everything's wedged and you want a clean slate (CE-side; preserves Confluent setup):

```bash
# 1. Delete all four apps:
for a in investigator-api app simulator bridge; do
    ibmcloud ce app delete --name "$a" --force
done

# 2. Delete the secrets (forces fresh creation from .env):
ibmcloud ce secret delete --name pm-app-secrets --force

# 3. Verify .env has no placeholders:
grep -n -E "xxxxx|your-confluent|your-sr|your-instance-id" .env

# 4. Redeploy:
./deploy/code-engine-deploy.sh

# 5. Re-import Orchestrate agents (in case URLs shifted):
./orchestrate/import.sh
```

Total: ~5 min. Confluent topics, schemas, and your SR role binding all persist.
