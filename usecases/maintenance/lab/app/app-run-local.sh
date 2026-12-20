#!/usr/bin/env bash
# app-run-local.sh — launch the Maintenance Demo stack locally.
#
# Run from lab/:
#   cd usecases/maintenance/lab
#   ./app/app-run-local.sh
#
# Ports:
#   8501  Streamlit frontend
#   8090  Simulator control API  (POST /control, GET /status, GET /healthz)
#
# Press Ctrl-C to stop all services.

set -euo pipefail

# ── Colours ──────────────────────────────────────────────────────────────────
GRN='\033[0;32m'; YLW='\033[1;33m'; CYN='\033[0;36m'
RED='\033[0;31m'; DIM='\033[2m'; BOLD='\033[1m'; NC='\033[0m'

ok()   { printf "  ${GRN}✓${NC}  %s\n" "$*"; }
warn() { printf "  ${YLW}⚠${NC}  %s\n" "$*"; }
skip() { printf "  ${DIM}○  %s${NC}\n" "$*"; }
step() { printf "  ${CYN}◌${NC}  %s\n" "$*"; }

# ── Header ────────────────────────────────────────────────────────────────────
printf "\n${CYN}"
printf ' ╔══════════════════════════════════════════════════════════════╗\n'
printf ' ║   ▓▓  MAINTENANCE DEMO  ░░  LOCAL STACK                     ║\n'
printf ' ║       Confluent Real-Time Streaming × watsonx Orchestrate    ║\n'
printf ' ╚══════════════════════════════════════════════════════════════╝\n'
printf "${NC}\n"

# ── Paths & env ───────────────────────────────────────────────────────────────
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
LAB_DIR="$(dirname "$SCRIPT_DIR")"
ENV_FILE="$LAB_DIR/.env"

if [ -f "$ENV_FILE" ]; then
    set -a; source "$ENV_FILE"; set +a
fi

: "${STREAMLIT_PORT:=8501}"
: "${SIMULATOR_CONTROL_PORT:=8090}"
: "${SIMULATOR_CONTROL_BIND:=127.0.0.1}"

cd "$LAB_DIR"

# ── PID tracking & cleanup ────────────────────────────────────────────────────
PIDS=()

cleanup() {
    printf "\n${YLW}  Stopping all services…${NC}\n"
    for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null || true; done
    for pid in "${PIDS[@]}"; do wait "$pid" 2>/dev/null || true; done
    printf "${GRN}  Done.${NC}\n"
}
trap cleanup EXIT INT TERM

# ─────────────────────────────────────────────────────────────────────────────
# [ 1 / 3 ]  STREAMING FOUNDATION
# ─────────────────────────────────────────────────────────────────────────────
printf "${BOLD}${CYN}[ 1 / 3 ]  STREAMING FOUNDATION${NC}\n"
printf "${DIM}  Kafka producer · alert bridge · Streamlit UI${NC}\n\n"

step "Starting sensor simulator…"
SIMULATOR_CONTROL_BIND="$SIMULATOR_CONTROL_BIND" \
SIMULATOR_CONTROL_PORT="$SIMULATOR_CONTROL_PORT" \
python -m app.simulator.control_server &
PIDS+=($!)
sleep 1
ok "Simulator ready  →  http://${SIMULATOR_CONTROL_BIND}:${SIMULATOR_CONTROL_PORT}/status"

step "Starting alert consumer…"
python -m app.simulator.alert_consumer &
PIDS+=($!)
ok "Alert consumer listening on equipment-alerts topic"

step "Starting Streamlit frontend…"
SIMULATOR_CONTROL_URL="http://${SIMULATOR_CONTROL_BIND}:${SIMULATOR_CONTROL_PORT}" \
streamlit run app/frontend/app.py \
    --server.address=0.0.0.0 \
    --server.port="$STREAMLIT_PORT" \
    --server.headless=true \
    --browser.gatherUsageStats=false &
PIDS+=($!)
sleep 1
ok "Frontend live  →  http://localhost:${STREAMLIT_PORT}"

printf "\n"

# ─────────────────────────────────────────────────────────────────────────────
# [ 2 / 3 ]  AGENT CONFIGURATION
# ─────────────────────────────────────────────────────────────────────────────
printf "${BOLD}${CYN}[ 2 / 3 ]  AGENT CONFIGURATION${NC}\n"
printf "${DIM}  Optional — configure agents in Orchestrate, then paste IDs into the app sidebar${NC}\n\n"

if [ -n "${WO_INSTANCE:-}" ] && [ -n "${WO_API_KEY:-}" ]; then
    ok "Orchestrate instance  →  ${WO_INSTANCE}"
else
    skip "Orchestrate not connected  (set WO_INSTANCE + WO_API_KEY in .env to enable agents)"
fi

if [ -n "${WO_MAINTENANCE_AGENT_ID:-}" ]; then
    ok "Phase 2 · Maintenance agent configured"
else
    skip "Phase 2 · Maintenance agent not set  (add WO_MAINTENANCE_AGENT_ID to .env)"
fi

if [ -n "${WO_ORCHESTRATION_ID:-}" ]; then
    ok "Phase 3 · Maintenance agent configured"
else
    skip "Phase 3 · Maintenance agent not set  (add WO_ORCHESTRATION_ID to .env)"
fi

printf "\n"

# ─────────────────────────────────────────────────────────────────────────────
# [ 3 / 3 ]  MCP INSPECTOR
# ─────────────────────────────────────────────────────────────────────────────
printf "${BOLD}${CYN}[ 3 / 3 ]  MCP INSPECTOR${NC}\n"
printf "${DIM}  Test your Kafka MCP tools directly before wiring them into Orchestrate${NC}\n\n"

if [ -n "${MCP_SERVER_URL:-}" ] && [ -n "${CONFLUENT_BOOTSTRAP_SERVERS:-}" ] && [ -n "${CONFLUENT_API_KEY:-}" ]; then
    MCP_SSE_URL="$(python3 - <<'PYEOF'
import os, urllib.parse
base = os.environ["MCP_SERVER_URL"].rstrip("/").removesuffix("/sse").rstrip("/") + "/sse"
params = urllib.parse.urlencode({
    "confluent_bootstrap_servers": os.environ["CONFLUENT_BOOTSTRAP_SERVERS"],
    "confluent_api_key":           os.environ["CONFLUENT_API_KEY"],
    "confluent_api_secret":        os.environ.get("CONFLUENT_API_SECRET", ""),
})
print(f"{base}?{params}")
PYEOF
)"
    ok "MCP server  →  ${MCP_SERVER_URL}"
    printf "\n"
    printf "  ${BOLD}To test MCP tools with the Inspector:${NC}\n"
    printf "  ${DIM}1.${NC}  Run:  ${GRN}DANGEROUSLY_OMIT_AUTH=true npx @modelcontextprotocol/inspector${NC}\n"
    printf "  ${DIM}2.${NC}  Transport:  ${CYN}SSE${NC}\n"
    printf "  ${DIM}3.${NC}  URL:\n\n"
    printf "       ${YLW}%s${NC}\n" "$MCP_SSE_URL"
else
    if [ -z "${MCP_SERVER_URL:-}" ]; then
        skip "MCP_SERVER_URL not set  (add it to .env — your instructor provides this after deploying)"
    else
        skip "MCP Inspector URL unavailable  (CONFLUENT_BOOTSTRAP_SERVERS or CONFLUENT_API_KEY missing)"
    fi
fi

printf "\n"

# ─────────────────────────────────────────────────────────────────────────────
# Ready banner
# ─────────────────────────────────────────────────────────────────────────────
printf "${GRN}"
printf ' ╔══════════════════════════════════════════════════════════════╗\n'
printf ' ║  ⚡  STACK IS LIVE — press Ctrl-C to stop all services       ║\n'
printf ' ╚══════════════════════════════════════════════════════════════╝\n'
printf "${NC}\n"
printf "  Frontend   ${CYN}http://localhost:${STREAMLIT_PORT}${NC}\n"
printf "  Simulator  ${CYN}http://localhost:${SIMULATOR_CONTROL_PORT}/status${NC}\n"
printf "\n"

# ── Wait for processes to run; trap cleans up on Ctrl-C / exit ───────────────
wait "${PIDS[@]}"
