#!/usr/bin/env bash
# Bootstrap the watsonx Orchestrate tenant-scoped env vars from IBM Cloud.
#
# What it populates in .env:
#   WO_CRN, WO_ORCHESTRATION_ID, WO_HOST_URL, WO_INSTANCE,
#   WO_DEPLOYMENT_PLATFORM
#
# All five derive from the service-instance CRN, which we fetch once via the
# `ibmcloud` CLI. Agent IDs are populated separately by ./import.sh.
# WO_API_KEY stays manual — IAM API keys aren't retrievable after creation.
#
# Prereqs:
#   - `ibmcloud` CLI on PATH and logged in (`ibmcloud login`)
#   - `jq` on PATH
#
# Usage:
#   ./orchestrate/bootstrap_env.sh
#   WO_INSTANCE_NAME=my-wxo ./orchestrate/bootstrap_env.sh   # pin a specific instance
# ============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
ENV_FILE="${PROJECT_DIR}/.env"
ENV_EXAMPLE="${PROJECT_DIR}/.env.example"

# ---------------------------------------------------------------------------
# Prereq checks
# ---------------------------------------------------------------------------
for bin in ibmcloud jq; do
    if ! command -v "$bin" >/dev/null 2>&1; then
        echo "ERROR: '$bin' not found on PATH."
        echo "  ibmcloud: https://cloud.ibm.com/docs/cli"
        echo "  jq:       https://stedolan.github.io/jq/"
        exit 1
    fi
done

if ! ibmcloud account show >/dev/null 2>&1; then
    echo "ERROR: ibmcloud is not logged in. Run 'ibmcloud login' (or 'ibmcloud login --sso') first."
    exit 1
fi

# ---------------------------------------------------------------------------
# Pick the watsonx-orchestrate instance
# ---------------------------------------------------------------------------
echo "=== Discovering watsonx Orchestrate instances ==="
INSTANCES_JSON="$(ibmcloud resource service-instances --service-name watsonx-orchestrate --output JSON 2>/dev/null || echo '[]')"

COUNT="$(echo "$INSTANCES_JSON" | jq 'length')"
if [ "$COUNT" -eq 0 ]; then
    echo "ERROR: no watsonx-orchestrate service instances found in the current IBM Cloud account/region."
    echo "  Check: ibmcloud target   (account + region)"
    echo "  List:  ibmcloud resource service-instances --service-name watsonx-orchestrate"
    exit 1
fi

PICK_NAME="${WO_INSTANCE_NAME:-}"

if [ -n "$PICK_NAME" ]; then
    SELECTED_JSON="$(echo "$INSTANCES_JSON" | jq --arg n "$PICK_NAME" '[.[] | select(.name == $n)] | .[0] // empty')"
    if [ -z "$SELECTED_JSON" ] || [ "$SELECTED_JSON" = "null" ]; then
        echo "ERROR: no instance named '$PICK_NAME' found."
        echo "Available:"
        echo "$INSTANCES_JSON" | jq -r '.[] | "  - \(.name)"'
        exit 1
    fi
elif [ "$COUNT" -eq 1 ]; then
    SELECTED_JSON="$(echo "$INSTANCES_JSON" | jq '.[0]')"
    echo "  Found 1 instance: $(echo "$SELECTED_JSON" | jq -r '.name')"
else
    echo "  Multiple instances found:"
    echo "$INSTANCES_JSON" | jq -r '.[] | "    - \(.name)"'
    echo
    read -r -p "  Enter instance name: " PICK_NAME
    SELECTED_JSON="$(echo "$INSTANCES_JSON" | jq --arg n "$PICK_NAME" '[.[] | select(.name == $n)] | .[0] // empty')"
    if [ -z "$SELECTED_JSON" ] || [ "$SELECTED_JSON" = "null" ]; then
        echo "ERROR: no instance named '$PICK_NAME' found."
        exit 1
    fi
fi

# ---------------------------------------------------------------------------
# Derive the 5 vars from the CRN
#
#   CRN format:
#     crn:v1:bluemix:public:watsonx-orchestrate:<region>:a/<account>:<instance-id>::
# ---------------------------------------------------------------------------
CRN="$(echo "$SELECTED_JSON" | jq -r '.id')"
if [ -z "$CRN" ] || [ "$CRN" = "null" ]; then
    echo "ERROR: couldn't read CRN (.id) from the selected instance."
    exit 1
fi

# Split CRN on ':' — bash arrays.
IFS=':' read -r -a PARTS <<< "$CRN"
REGION="${PARTS[5]}"
ACCOUNT_SCOPE="${PARTS[6]}"        # e.g., "a/<account-id>"
INSTANCE_ID="${PARTS[7]}"
ACCOUNT_ID="${ACCOUNT_SCOPE#a/}"   # strip "a/" prefix

if [ -z "$REGION" ] || [ -z "$ACCOUNT_ID" ] || [ -z "$INSTANCE_ID" ]; then
    echo "ERROR: CRN didn't parse as expected: $CRN"
    exit 1
fi

WO_CRN="$CRN"
WO_ORCHESTRATION_ID="${ACCOUNT_ID}_${INSTANCE_ID}"
WO_HOST_URL="https://${REGION}.watson-orchestrate.cloud.ibm.com"
WO_INSTANCE="https://api.${REGION}.watson-orchestrate.cloud.ibm.com/instances/${INSTANCE_ID}"
WO_DEPLOYMENT_PLATFORM="ibmcloud"

echo
echo "=== Resolved values ==="
echo "  region:                   $REGION"
echo "  WO_CRN:                  $WO_CRN"
echo "  WO_ORCHESTRATION_ID:     $WO_ORCHESTRATION_ID"
echo "  WO_HOST_URL:             $WO_HOST_URL"
echo "  WO_INSTANCE:         $WO_INSTANCE"
echo "  WO_DEPLOYMENT_PLATFORM:  $WO_DEPLOYMENT_PLATFORM"

# ---------------------------------------------------------------------------
# Upsert into .env
# ---------------------------------------------------------------------------
upsert_env() {
    local key="$1"
    local value="$2"

    if [ ! -f "$ENV_FILE" ]; then
        if [ -f "$ENV_EXAMPLE" ]; then
            cp "$ENV_EXAMPLE" "$ENV_FILE"
        else
            : > "$ENV_FILE"
        fi
    fi

    if grep -qE "^${key}=" "$ENV_FILE"; then
        sed -i.bak "s|^${key}=.*|${key}=${value}|" "$ENV_FILE"
        rm -f "${ENV_FILE}.bak"
        echo "  ✓ ${key} updated"
    else
        printf '\n%s=%s\n' "$key" "$value" >> "$ENV_FILE"
        echo "  ✓ ${key} appended"
    fi
}

echo
echo "=== Updating ${ENV_FILE} ==="
upsert_env WO_CRN                  "$WO_CRN"
upsert_env WO_ORCHESTRATION_ID     "$WO_ORCHESTRATION_ID"
upsert_env WO_HOST_URL             "$WO_HOST_URL"
upsert_env WO_INSTANCE         "$WO_INSTANCE"
upsert_env WO_DEPLOYMENT_PLATFORM  "$WO_DEPLOYMENT_PLATFORM"

echo
echo "Done. Still to set manually:"
echo "  - WO_API_KEY  (from IBM Cloud IAM → API keys, or 'ibmcloud iam api-key-create <name>')"
echo "Then run ./orchestrate/import.sh to populate the agent IDs."
