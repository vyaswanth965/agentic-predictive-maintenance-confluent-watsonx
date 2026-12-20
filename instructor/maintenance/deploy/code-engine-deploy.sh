#!/usr/bin/env bash
# ============================================================================
# code-engine-deploy.sh
#
# Deploys the instructor-side backend services to IBM Code Engine.
#
# Services
#   investigator-api  FastAPI + embedded Postgres 16 (public HTTPS)
#   mcp-server        MCP SSE server wrapping investigator-api (public HTTPS)
#
# Students run the lab locally via lab/app/app-run-local.sh, pointing at the
# INVESTIGATOR_API_URL produced by this script.
#
# Usage
#   cp instructor/maintenance/deploy/.env.example instructor/maintenance/deploy/.env   # fill in first
#   cp usecases/maintenance/lab/.env.example usecases/maintenance/lab/.env             # fill in first
#   ./instructor/maintenance/deploy/code-engine-deploy.sh [branch]
#
# WO_API_KEY doubles as the IBM Cloud API key for login + ICR auth.
# ============================================================================
set -euo pipefail

# ── Colours ──────────────────────────────────────────────────────────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m'

# ── Paths ─────────────────────────────────────────────────────────────────────

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

# instructor/maintenance/deploy/ → instructor/maintenance/ → instructor/ → repo root
REPO_ROOT="$(dirname "$(dirname "$(dirname "$SCRIPT_DIR")")")"
MAINTENANCE_DIR="${REPO_ROOT}/usecases/maintenance"
ENV_FILE="${SCRIPT_DIR}/.env"
LAB_ENV_FILE="${MAINTENANCE_DIR}/lab/.env"

# ── Load instructor .env ──────────────────────────────────────────────────────
if [ -f "$ENV_FILE" ]; then
    echo "Loading $ENV_FILE..."
    set -a
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    set +a
else
    echo -e "${YELLOW}⚠  $ENV_FILE not found — using exported environment only.${NC}"
    echo "   Run: cp instructor/maintenance/deploy/.env.example instructor/maintenance/deploy/.env  and fill in credentials."
    echo ""
fi

# ── Configuration (all overridable via env) ───────────────────────────────────
: "${WO_API_KEY:?WO_API_KEY is required (IBM Cloud API key + ICR auth)}"
: "${RESOURCE_GROUP:?RESOURCE_GROUP is required (TechZone env ID)}"

GITHUB_REPO="${GITHUB_REPO:-https://github.com/vyaswanth965/agentic-predictive-maintenance-confluent-watsonx.git}"
BRANCH_NAME="${1:-${BRANCH_NAME:-main}}"
REGION="${REGION:-us-south}"
IMAGE_REGISTRY="${IMAGE_REGISTRY:-us.icr.io}"
CE_PROJECT_NAME="${CE_PROJECT_NAME:-ce-${RESOURCE_GROUP}}"
REGISTRY_SECRET_NAME="${REGISTRY_SECRET_NAME:-pm-cr-secret}"
SSH_SECRET_NAME="${SSH_SECRET_NAME:-pm-ghe-ssh-secret}"
APP_SECRET_NAME="${APP_SECRET_NAME:-pm-app-secrets}"
# Build context is repo root so both usecases/maintenance/ and instructor/maintenance/ are reachable.
BUILD_CONTEXT="."

# ── Banner ────────────────────────────────────────────────────────────────────
echo ""
echo -e "${CYAN}╔════════════════════════════════════════════════════════════╗${NC}"
echo -e "${CYAN}║                                                            ║${NC}"
echo -e "${CYAN}║     ${GREEN}IBM Code Engine — Instructor Backend Services${CYAN}       ║${NC}"
echo -e "${CYAN}║                                                            ║${NC}"
echo -e "${CYAN}╚════════════════════════════════════════════════════════════╝${NC}"
echo ""

# ── Interactive service selection ─────────────────────────────────────────────
echo -e "${BLUE}┌────────────────────────────────────────────────────────────┐${NC}"
echo -e "${BLUE}│${NC}  ${YELLOW}Which services do you want to deploy?${NC}                   ${BLUE}│${NC}"
echo -e "${BLUE}├────────────────────────────────────────────────────────────┤${NC}"
echo -e "${BLUE}│${NC}                                                            ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}  ${GREEN}1.${NC} investigator-api   FastAPI + embedded Postgres      ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}     ${CYAN}→ Port 8080 · min-scale 1 (keeps DB warm)${NC}           ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}                                                            ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}  ${GREEN}2.${NC} mcp-server         MCP tools over SSE               ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}     ${CYAN}→ Port 8000 · requires investigator-api URL${NC}         ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}                                                            ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}  ${GREEN}3.${NC} Both services      Deploy 1 then 2                  ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}                                                            ${BLUE}│${NC}"
echo -e "${BLUE}└────────────────────────────────────────────────────────────┘${NC}"
echo ""
echo -ne "${YELLOW}Enter your choice [1-3]: ${NC}"
read -r DEPLOY_CHOICE
echo ""

case $DEPLOY_CHOICE in
    1) DEPLOY_API=true;  DEPLOY_MCP=false
       echo -e "${GREEN}✓ Selected: investigator-api${NC}" ;;
    2) DEPLOY_API=false; DEPLOY_MCP=true
       echo -e "${GREEN}✓ Selected: mcp-server${NC}" ;;
    3) DEPLOY_API=true;  DEPLOY_MCP=true
       echo -e "${GREEN}✓ Selected: both services${NC}" ;;
    *)
       echo -e "${RED}✗ Invalid choice. Run the script again and select 1–3.${NC}"
       exit 1 ;;
esac
echo ""

# ── Pre-flight: verify source directories that Dockerfiles COPY ───────────────
echo -e "${YELLOW}Running pre-flight checks…${NC}"
PREFLIGHT_OK=true

check_path() {
    local path="$1" label="$2"
    if [ ! -e "${REPO_ROOT}/${path}" ]; then
        echo -e "  ${RED}✗ Missing: ${path}${NC}  (needed by $label)"
        PREFLIGHT_OK=false
    else
        echo -e "  ${GREEN}✓ Found:   ${path}${NC}"
    fi
}

[ "$DEPLOY_API" = true ] && check_path "instructor/maintenance/investigator"                "api.Dockerfile"
[ "$DEPLOY_API" = true ] && check_path "instructor/maintenance/mcp/dbs/setup/01_schema.sql" "api.Dockerfile"
[ "$DEPLOY_MCP" = true ] && check_path "instructor/maintenance/mcp/server.py"               "mcp/Dockerfile"
[ "$DEPLOY_MCP" = true ] && check_path "instructor/maintenance/mcp/tools"                   "mcp/Dockerfile"

if [ "$PREFLIGHT_OK" = false ]; then
    echo ""
    echo -e "${RED}Pre-flight failed. Fix the missing paths above before deploying.${NC}"
    exit 1
fi
echo ""

# ── IBM Cloud login ───────────────────────────────────────────────────────────
ibmcloud config --check-version=false >/dev/null

if ibmcloud account show >/dev/null 2>&1; then
    echo -e "${GREEN}✓ Already logged in to IBM Cloud${NC}"
    ibmcloud target -g "$RESOURCE_GROUP" -r "$REGION" >/dev/null
else
    echo -e "${YELLOW}Logging in to IBM Cloud…${NC}"
    ibmcloud login --apikey "$WO_API_KEY" -r "$REGION" -g "$RESOURCE_GROUP" >/dev/null
    echo -e "${GREEN}✓ Logged in${NC}"
fi

echo -e "${YELLOW}Installing/updating CE + CR plugins…${NC}"
ibmcloud plugin install code-engine        -f >/dev/null
ibmcloud plugin install container-registry -f >/dev/null
echo ""

# ── Resolve ICR namespace ─────────────────────────────────────────────────────
RESOURCE_GROUP_ID="$(ibmcloud resource group "$RESOURCE_GROUP" --output json | jq -r '.[0].id')"
IMAGE_NAMESPACE="$(ibmcloud cr namespace-list -v -o json \
    | jq -r --arg rg "$RESOURCE_GROUP_ID" '.[] | select(.resource_group == $rg) | .name' \
    | head -1)"

if [ -z "$IMAGE_NAMESPACE" ]; then
    echo -e "${RED}✗ No ICR namespace found for resource group: $RESOURCE_GROUP${NC}"
    exit 4
fi
echo -e "${GREEN}✓ ICR namespace: ${IMAGE_NAMESPACE}${NC}"

# ── Select / create CE project ────────────────────────────────────────────────
echo -e "${YELLOW}Setting up Code Engine project '${CE_PROJECT_NAME}'…${NC}"
if ibmcloud ce project get --name "$CE_PROJECT_NAME" >/dev/null 2>&1; then
    ibmcloud ce project select --name "$CE_PROJECT_NAME" >/dev/null
    echo -e "${GREEN}✓ Project selected${NC}"
else
    ibmcloud ce project create --name "$CE_PROJECT_NAME" >/dev/null
    ibmcloud ce project select --name "$CE_PROJECT_NAME" >/dev/null
    echo -e "${GREEN}✓ Project created${NC}"
fi

echo ""
echo -e "  CE project:   ${CYAN}$CE_PROJECT_NAME${NC}"
echo -e "  Registry:     ${CYAN}$IMAGE_REGISTRY/$IMAGE_NAMESPACE${NC}"
echo -e "  Repo:         ${CYAN}$GITHUB_REPO  (branch: $BRANCH_NAME)${NC}"
echo ""

# ── Registry secret ───────────────────────────────────────────────────────────
echo -e "${YELLOW}Upserting registry secret '${REGISTRY_SECRET_NAME}'…${NC}"
if ibmcloud ce registry get --name "$REGISTRY_SECRET_NAME" >/dev/null 2>&1; then
    ibmcloud ce registry delete --name "$REGISTRY_SECRET_NAME" --force >/dev/null
fi
ibmcloud ce registry create \
    --name "$REGISTRY_SECRET_NAME" \
    --server "$IMAGE_REGISTRY" \
    --username iamapikey --password "$WO_API_KEY" >/dev/null
echo -e "${GREEN}✓ Registry secret ready${NC}"

# ── SSH secret ────────────────────────────────────────────────────────────────
SSH_FLAG=()
if [ -z "${PRIVATE_KEY_PATH:-}" ]; then
    for candidate in "$HOME/.ssh/id_ed25519" "$HOME/.ssh/id_rsa"; do
        [ -f "$candidate" ] && PRIVATE_KEY_PATH="$candidate" && break
    done
fi

if [ -n "${PRIVATE_KEY_PATH:-}" ] && [ -f "$PRIVATE_KEY_PATH" ]; then
    echo -e "${YELLOW}Upserting SSH secret '${SSH_SECRET_NAME}' (${PRIVATE_KEY_PATH})…${NC}"
    if ibmcloud ce secret get --name "$SSH_SECRET_NAME" >/dev/null 2>&1; then
        ibmcloud ce secret delete --name "$SSH_SECRET_NAME" --force >/dev/null
    fi
    ibmcloud ce secret create --name "$SSH_SECRET_NAME" \
        --format ssh --key-path "$PRIVATE_KEY_PATH" >/dev/null
    SSH_FLAG=(--git-repo-secret "$SSH_SECRET_NAME")
    echo -e "${GREEN}✓ SSH secret ready${NC}"
else
    echo -e "${YELLOW}⚠  No SSH key found — assuming public repo.${NC}"
fi


# ── Build + deploy helper ─────────────────────────────────────────────────────
# Usage: build_and_deploy <app-name> <dockerfile-path> <app-flags...>
# dockerfile-path is relative to BUILD_CONTEXT (repo root).
build_and_deploy() {
    local name="$1"
    local dockerfile="$2"
    local image_tag="${IMAGE_REGISTRY}/${IMAGE_NAMESPACE}/${name}:latest"
    shift 2
    local app_flags=("$@")

    echo ""
    echo -e "${CYAN}════════════════════════════════════════════════════════════${NC}"
    echo -e "${CYAN}  Deploying: ${YELLOW}${name}${NC}"
    echo -e "${CYAN}════════════════════════════════════════════════════════════${NC}"

    echo -e "${YELLOW}  Configuring build…${NC}"
    local build_args=(
        --source "$GITHUB_REPO" --commit "$BRANCH_NAME"
        --context-dir "$BUILD_CONTEXT" --dockerfile "$dockerfile"
        --strategy dockerfile
        --image "$image_tag"
        --registry-secret "$REGISTRY_SECRET_NAME"
        "${SSH_FLAG[@]}"
        --timeout 1200 --size large
    )

    if ibmcloud ce build get --name "${name}-build" >/dev/null 2>&1; then
        ibmcloud ce build update --name "${name}-build" "${build_args[@]}" >/dev/null
    else
        ibmcloud ce build create --name "${name}-build" "${build_args[@]}" >/dev/null
    fi

    echo -e "${YELLOW}  Building image (~2–4 min)…${NC}"
    ibmcloud ce buildrun submit --build "${name}-build" --wait # >/dev/null
    echo -e "${GREEN}  ✓ Image pushed: ${image_tag}${NC}"

    echo -e "${YELLOW}  Deploying application…${NC}"
    if ibmcloud ce application get --name "$name" >/dev/null 2>&1; then
        ibmcloud ce application update --name "$name" \
            --image "$image_tag" \
            --registry-secret "$REGISTRY_SECRET_NAME" \
            "${app_flags[@]}" --wait >/dev/null
    else
        ibmcloud ce application create --name "$name" \
            --image "$image_tag" \
            --registry-secret "$REGISTRY_SECRET_NAME" \
            "${app_flags[@]}" --wait >/dev/null
    fi
    echo -e "${GREEN}  ✓ Application live${NC}"
}

# ── Helper: get app URL ───────────────────────────────────────────────────────
get_url() {
    ibmcloud ce application get --name "$1" --output json 2>/dev/null | jq -r '.status.url // empty'
}

# ── Helper: write/update a key in the given .env file ────────────────────────
upsert_env() {
    local key="$1" value="$2" file="${3:-$ENV_FILE}"
    [ -f "$file" ] || touch "$file"
    if grep -qE "^${key}=" "$file"; then
        sed -i.bak "s|^${key}=.*|${key}=${value}|" "$file" && rm -f "${file}.bak"
    else
        printf '\n%s=%s\n' "$key" "$value" >> "$file"
    fi
}

# ── Initialise URL variables ──────────────────────────────────────────────────
INVESTIGATOR_API_URL="${INVESTIGATOR_API_URL:-}"
MCP_SERVER_URL="${MCP_SERVER_URL:-}"

# Fetch URL for a service skipped this run (already deployed).
[ "$DEPLOY_API" = false ] && INVESTIGATOR_API_URL="$(get_url investigator-api)"
[ "$DEPLOY_MCP" = false ] && MCP_SERVER_URL="$(get_url mcp-server)"

# ============================================================================
# 1. investigator-api
#    Embeds Postgres 16 at 127.0.0.1:5432 (CE can't route raw TCP between
#    apps). min-scale 1 keeps the database warm — scale-to-zero wipes it.
# ============================================================================
if [ "$DEPLOY_API" = true ]; then
    API_FLAGS=(
        --port 8080
        --min-scale 1 --max-scale 1
        --cpu 1 --memory 2G
        --env INVESTIGATOR_DATABASE_URL=postgresql://investigator_ro:investigator_ro@127.0.0.1:5432/maintenance
    )
    build_and_deploy "investigator-api" "instructor/maintenance/deploy/api.Dockerfile" "${API_FLAGS[@]}"
    INVESTIGATOR_API_URL="$(get_url investigator-api)"
fi

# ============================================================================
# 2. mcp-server
#    MCP SSE server — proxies investigator-api tools to MCP clients.
#    Must deploy after investigator-api so INVESTIGATOR_API_URL is known.
# ============================================================================
if [ "$DEPLOY_MCP" = true ]; then
    if [ -z "$INVESTIGATOR_API_URL" ]; then
        echo -e "${RED}✗ Cannot deploy mcp-server: INVESTIGATOR_API_URL is empty.${NC}"
        echo "  Deploy investigator-api first (option 1), or set INVESTIGATOR_API_URL in instructor/maintenance/deploy/.env."
        exit 1
    fi
    MCP_FLAGS=(
        --port 8000
        --min-scale 1 --max-scale 1
        --cpu 0.5 --memory 1G
        --env INVESTIGATOR_API_URL="$INVESTIGATOR_API_URL"
        --env MCP_TRANSPORT=sse
        --env MCP_HOST=0.0.0.0
        --env MCP_PORT=8000
    )
    build_and_deploy "mcp-server" "instructor/maintenance/mcp/Dockerfile" "${MCP_FLAGS[@]}"
    MCP_SERVER_URL="$(get_url mcp-server)"
fi

# ── Persist resolved URLs ─────────────────────────────────────────────────────
# instructor/maintenance/deploy/.env only — students copy these values into lab/.env manually
[ -n "$INVESTIGATOR_API_URL" ] && upsert_env INVESTIGATOR_API_URL "$INVESTIGATOR_API_URL" "$ENV_FILE"
[ -n "$MCP_SERVER_URL"       ] && upsert_env MCP_SERVER_URL       "$MCP_SERVER_URL"       "$ENV_FILE"

# ── Deployment summary ────────────────────────────────────────────────────────
echo ""
echo -e "${GREEN}╔════════════════════════════════════════════════════════════╗${NC}"
echo -e "${GREEN}║                                                            ║${NC}"
echo -e "${GREEN}║                  ${YELLOW}Deployment Complete!${GREEN}                     ║${NC}"
echo -e "${GREEN}║                                                            ║${NC}"
echo -e "${GREEN}╚════════════════════════════════════════════════════════════╝${NC}"
echo ""

if [ -n "$INVESTIGATOR_API_URL" ]; then
    echo -e "${CYAN}┌─ investigator-api ─────────────────────────────────────────┐${NC}"
    echo -e "${GREEN}  URL:    ${NC}${INVESTIGATOR_API_URL}"
    echo -e "${GREEN}  Health: ${NC}${INVESTIGATOR_API_URL}/healthz"
    echo -e "${GREEN}  Docs:   ${NC}${INVESTIGATOR_API_URL}/docs"
    echo -e "${CYAN}└────────────────────────────────────────────────────────────┘${NC}"
    echo ""
fi

if [ -n "$MCP_SERVER_URL" ]; then
    echo -e "${CYAN}┌─ mcp-server ───────────────────────────────────────────────┐${NC}"
    echo -e "${GREEN}  SSE:    ${NC}${MCP_SERVER_URL}/sse"
    echo -e "${CYAN}└────────────────────────────────────────────────────────────┘${NC}"
    echo ""
fi

# ── Next steps ────────────────────────────────────────────────────────────────
echo -e "${YELLOW}Next steps:${NC}"
echo "  1. Copy INVESTIGATOR_API_URL and MCP_SERVER_URL from instructor/maintenance/deploy/.env"
echo "  2. Share both values with students — they paste them into their lab/.env manually"
echo "  3. Students run:  cd usecases/maintenance/lab && ./app/app-run-local.sh"
if [ -n "$MCP_SERVER_URL" ]; then
    echo "  3. Point your MCP client at: ${MCP_SERVER_URL}/sse"
fi
echo ""

# Made with IBM Bob
