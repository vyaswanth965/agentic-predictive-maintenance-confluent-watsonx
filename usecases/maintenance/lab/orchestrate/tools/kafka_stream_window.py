"""Real-time sensor window over the Confluent Kafka stream. Asks the
investigator-api to tail sensor-readings for the last N seconds on a machine
and returns per-sensor summaries (min/max/avg/count/last_value).
"""

import json
import urllib.parse
import urllib.request

from ibm_watsonx_orchestrate.agent_builder.tools import tool

INVESTIGATOR_API_URL = "__INVESTIGATOR_API_URL__"


@tool(name="kafka_stream_window",
      description="Summarize the last N seconds of sensor readings from Kafka for a machine. "
                  "Use when asked 'what has the temperature been in the last X seconds?' and "
                  "similar live-pulse questions.")
def kafka_stream_window(machine_id: str, sensor_type: str = "", window_seconds: int = 10) -> dict:
    if not INVESTIGATOR_API_URL or INVESTIGATOR_API_URL.startswith("__"):
        return {"status": "error", "error": "INVESTIGATOR_API_URL not set at import time"}
    params = {"machine_id": machine_id, "window_seconds": int(window_seconds)}
    if sensor_type:
        params["sensor_type"] = sensor_type
    url = f"{INVESTIGATOR_API_URL.rstrip('/')}/stream_window?{urllib.parse.urlencode(params)}"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        return {"status": "error", "error": str(exc)}
