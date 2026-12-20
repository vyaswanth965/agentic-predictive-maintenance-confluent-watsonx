#!/usr/bin/env bash
# Imports all tools, the history-bundle package (with maintenance.sqlite), the
# knowledge bases, and both agents into watsonx Orchestrate, then upserts
# WO_MAINTENANCE_AGENT_ID into .env.
#
# Usage:
#   ./orchestrate/import.sh                # default — `orchestrate env add`
#                                          #   then activate, then import
#   ./orchestrate/import.sh -r             # skip env add, go straight to
#   ./orchestrate/import.sh --reuse-env    #   activate. Use on re-runs after
#                                          #   the env was created (avoids the
#                                          #   y/N overwrite prompt the CLI
#                                          #   throws when the name exists).
set -euo pipefail

REUSE_ENV=false
while [[ $# -gt 0 ]]; do
    case "$1" in
        -r|--reuse-env)
            REUSE_ENV=true
            shift
            ;;
        -h|--help)
            sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            echo "ERROR: unknown option '$1'" >&2
            echo "Usage: $0 [-r|--reuse-env]" >&2
            exit 2
            ;;
    esac
done

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
ENV_FILE="${PROJECT_DIR}/.env"
ENV_EXAMPLE="${PROJECT_DIR}/.env.example"
ADK_ENV_NAME="${WO_ADK_ENV_NAME:-wxo}"
BUNDLE_DIR="${SCRIPT_DIR}/tools/history-bundle"

ORCHESTRATE="$(command -v orchestrate)" || { echo "orchestrate CLI not on PATH"; exit 1; }

[ -f "$ENV_FILE" ] && { set -a; . "$ENV_FILE"; set +a; }

if [ -z "${WO_INSTANCE:-}" ] || [ -z "${WO_API_KEY:-}" ]; then
    echo "ERROR: WO_INSTANCE and WO_API_KEY must be set in ${ENV_FILE}"; exit 1
fi

echo "=== Configuring ADK environment '${ADK_ENV_NAME}' ==="
if [ "$REUSE_ENV" = "true" ]; then
    echo "  --reuse-env set — skipping 'env add', going straight to activate"
else
    # `orchestrate env add` errors if the name already exists; some CLI
    # versions prompt y/N instead. Run only on first import (without -r).
    if ! "$ORCHESTRATE" env add -n "$ADK_ENV_NAME" -u "$WO_INSTANCE" --type ibm_iam 2>&1 | tee /tmp/wxo_env_add.log; then
        grep -qiE 'exist|already' /tmp/wxo_env_add.log || { cat /tmp/wxo_env_add.log; exit 1; }
    fi
    rm -f /tmp/wxo_env_add.log
fi
"$ORCHESTRATE" env activate "$ADK_ENV_NAME" --api-key "$WO_API_KEY"

# --- Rebuild the sqlite snapshot if missing ---------------------------------
if [ ! -f "${BUNDLE_DIR}/maintenance.sqlite" ]; then
    echo "=== Building maintenance.sqlite ==="
    bash "${BUNDLE_DIR}/build.sh"
fi

# --- Stage tools with env values baked in -----------------------------------
TOOL_STAGE="$(mktemp -d)"
trap 'rm -rf "$TOOL_STAGE"' EXIT

sed_escape() { printf '%s' "$1" | sed -e 's|[\\|&]|\\&|g'; }
API=$(sed_escape "${INVESTIGATOR_API_URL:-}")
INST=$(sed_escape "${WO_INSTANCE:-}")
KEY=$(sed_escape "${WO_API_KEY:-}")

stage_tool() {
    local src="${SCRIPT_DIR}/tools/$1"
    local dst="${TOOL_STAGE}/$1"
    cp "$src" "$dst"
    sed -i.bak -e "s|__INVESTIGATOR_API_URL__|${API}|g" \
               -e "s|__WO_INSTANCE__|${INST}|g" \
               -e "s|__WO_API_KEY__|${KEY}|g" "$dst" && rm -f "${dst}.bak"
    # (second arg was used for consult_investigator's agent-id bake-in; no longer needed)
    echo "$dst"
}

echo "=== Importing single-file tools ==="
# Live-DB read path (investigator-api) + kafka real-time. Historical lookups
# live in the history-bundle tool imported below.
for t in list_tables.py describe_table.py run_read_only_query.py \
         recent_anomalies.py \
         kafka_stream_window.py kafka_threshold_crossed.py; do
    staged="$(stage_tool "$t")"
    echo "  import $t"
    "$ORCHESTRATE" tools import --kind python --file "$staged"
done

# --- Import the history bundle (multi-file, with sqlite) --------------------
echo "=== Importing history-bundle ==="
"$ORCHESTRATE" tools import \
    --kind python \
    --file  "${BUNDLE_DIR}/maintenance_history_lookup.py" \
    --package-root "${BUNDLE_DIR}" \
    --requirements-file "${BUNDLE_DIR}/requirements.txt"

# --- Knowledge bases + agents -----------------------------------------------
echo "=== Importing knowledge bases ==="
KB_DIR="${SCRIPT_DIR}/knowledge-bases"
RUNBOOK_PDF="${SCRIPT_DIR}/knowledge-bases/runbook.pdf"

if ls "${KB_DIR}"/*.yaml >/dev/null 2>&1; then
    if [ -f "${RUNBOOK_PDF}" ]; then
        ( cd "${KB_DIR}" && for kb in *.yaml; do
            echo "  import ${kb}"; "$ORCHESTRATE" knowledge-bases import --file "${kb}"
          done )
    else
        echo "  NOTE: ${RUNBOOK_PDF} not found — skipping knowledge-base import."
        echo "        From ./usecases/maintenance, build it with: (cd one-time && ./build.sh)"
    fi
fi

echo "=== Importing agents ==="
"$ORCHESTRATE" agents import --file "${SCRIPT_DIR}/agents/db_investigator_agent.yaml"
"$ORCHESTRATE" agents import --file "${SCRIPT_DIR}/agents/maintenance_triage_agent.yaml"

# --- Resolve maintenance agent ID, write to .env ----------------------------
# Only the maintenance agent ID is needed here.
AGENTS_JSON="$("$ORCHESTRATE" agents list -v)"
resolve_id() {
    echo "$AGENTS_JSON" | jq -r --arg n "$1" \
        '[.. | objects | select(.name == $n and has("id") and has("kind"))] | .[0].id // empty'
}
MAINTENANCE_ID=$(resolve_id maintenance_triage_agent)

upsert_env() {
    [ -z "$2" ] && { echo "  ✗ $1 unresolved"; return; }
    [ -f "$ENV_FILE" ] || { [ -f "$ENV_EXAMPLE" ] && cp "$ENV_EXAMPLE" "$ENV_FILE" || : > "$ENV_FILE"; }
    if grep -qE "^$1=" "$ENV_FILE"; then
        sed -i.bak "s|^$1=.*|$1=$2|" "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
    else
        printf '\n%s=%s\n' "$1" "$2" >> "$ENV_FILE"
    fi
    echo "  ✓ $1=$2"
}
upsert_env WO_MAINTENANCE_AGENT_ID "$MAINTENANCE_ID"

echo "=== Done ==="
"$ORCHESTRATE" agents list

echo
echo "If needed, start from repo root with:"
echo "  git clone https://github.com/vyaswanth965/agentic-predictive-maintenance-confluent-watsonx.git"
echo "  cd agentic-predictive-maintenance-confluent-watsonx"
echo "  git checkout version0"
echo "  cd ./usecases/maintenance"
echo
echo "Next: attach Orchestrate's email tool to maintenance_triage_agent in the"
echo "agent builder UI."
