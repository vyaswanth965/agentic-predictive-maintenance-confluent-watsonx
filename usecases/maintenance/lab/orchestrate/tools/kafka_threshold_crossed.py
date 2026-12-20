"""Finds the first moment a sensor crossed a threshold within a lookback window.
Proxies to investigator-api which runs the actual Kafka consumer.
Returns {crossed, first_crossing_ts, value_at_crossing} or crossed=false.
"""

import json
import urllib.parse
import urllib.request

from ibm_watsonx_orchestrate.agent_builder.tools import tool

INVESTIGATOR_API_URL = "__INVESTIGATOR_API_URL__"


@tool(name="kafka_threshold_crossed",
      description="When did the sensor first cross a threshold? direction ∈ {above, below}. "
                  "Use for questions like 'when did vibration first break 4.0 mm/s?'.")
def kafka_threshold_crossed(machine_id: str, sensor_type: str, threshold: float,
                            direction: str = "above", lookback_seconds: int = 600) -> dict:
    if not INVESTIGATOR_API_URL or INVESTIGATOR_API_URL.startswith("__"):
        return {"status": "error", "error": "INVESTIGATOR_API_URL not set at import time"}
    params = {
        "machine_id": machine_id,
        "sensor_type": sensor_type,
        "threshold": float(threshold),
        "direction": direction,
        "lookback_seconds": int(lookback_seconds),
    }
    url = f"{INVESTIGATOR_API_URL.rstrip('/')}/threshold_crossed?{urllib.parse.urlencode(params)}"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        return {"status": "error", "error": str(exc)}
