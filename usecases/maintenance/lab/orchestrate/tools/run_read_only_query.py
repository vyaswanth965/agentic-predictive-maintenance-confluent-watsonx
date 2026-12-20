"""Execute a read-only SELECT via investigator-api."""

import json
import os
import urllib.error
import urllib.request

from ibm_watsonx_orchestrate.agent_builder.tools import tool

API = (os.environ.get("INVESTIGATOR_API_URL") or "__INVESTIGATOR_API_URL__").rstrip("/")


@tool(
    name="run_read_only_query",
    description="Executes a single read-only SELECT statement against the maintenance database and returns up to 500 rows.",
)
def run_read_only_query(sql: str) -> dict:
    if not API:
        return {"status": "error", "error": "INVESTIGATOR_API_URL not set"}
    payload = json.dumps({"sql": sql}).encode("utf-8")
    req = urllib.request.Request(
        f"{API}/query",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return {"status": "error", "error": f"HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')[:300]}"}
    except Exception as exc:
        return {"status": "error", "error": str(exc)}
