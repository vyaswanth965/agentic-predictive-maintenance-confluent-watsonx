"""Describe a table's columns via investigator-api."""

import json
import os
import urllib.error
import urllib.parse
import urllib.request

from ibm_watsonx_orchestrate.agent_builder.tools import tool

API = (os.environ.get("INVESTIGATOR_API_URL") or "__INVESTIGATOR_API_URL__").rstrip("/")


def _get(path: str, params: dict | None = None) -> dict:
    if not API:
        return {"status": "error", "error": "INVESTIGATOR_API_URL not set"}
    url = f"{API}{path}"
    if params:
        qs = "&".join(f"{k}={urllib.parse.quote(str(v))}" for k, v in params.items() if v is not None)
        url = f"{url}?{qs}"
    try:
        with urllib.request.urlopen(url, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return {"status": "error", "error": f"HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')[:300]}"}
    except Exception as exc:
        return {"status": "error", "error": str(exc)}


@tool(
    name="describe_table",
    description="Returns column names and types for a public table in the maintenance database.",
)
def describe_table(name: str) -> dict:
    return _get("/describe_table", {"name": name})
