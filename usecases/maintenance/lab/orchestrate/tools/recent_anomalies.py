"""Recent anomaly events via investigator-api."""

import json
import os
import urllib.error
import urllib.parse
import urllib.request

from ibm_watsonx_orchestrate.agent_builder.tools import tool

API = (os.environ.get("INVESTIGATOR_API_URL") or "__INVESTIGATOR_API_URL__").rstrip("/")


def _get(path: str, params: dict) -> dict:
    if not API:
        return {"status": "error", "error": "INVESTIGATOR_API_URL not set"}
    qs = "&".join(f"{k}={urllib.parse.quote(str(v))}" for k, v in params.items() if v is not None)
    url = f"{API}{path}?{qs}" if qs else f"{API}{path}"
    try:
        with urllib.request.urlopen(url, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return {"status": "error", "error": f"HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')[:300]}"}
    except Exception as exc:
        return {"status": "error", "error": str(exc)}


@tool(
    name="recent_anomalies",
    description="Returns anomaly events from the last N hours, optionally filtered by machine_id and sensor_type.",
)
def recent_anomalies(
    machine_id: str | None = None,
    sensor_type: str | None = None,
    hours: int = 24,
) -> dict:
    return _get("/recent_anomalies", {
        "machine_id": machine_id,
        "sensor_type": sensor_type,
        "hours": hours,
    })
