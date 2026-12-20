"""MCP tool: kafka_stream_window — live sensor readings from the sensor-readings Kafka topic.

Alias of stream_window; kept here under the Orchestrate tool name for consistency.
"""

from __future__ import annotations

import httpx
from mcp.types import TextContent, Tool

TOOL_DEF = Tool(
    name="kafka_stream_window",
    description=(
        "Return a summary of raw sensor readings for a machine over the last "
        "N seconds. Reads directly from the sensor-readings Kafka topic."
    ),
    inputSchema={
        "type": "object",
        "properties": {
            "machine_id": {
                "type": "string",
                "description": "Machine identifier.",
            },
            "sensor_type": {
                "type": "string",
                "description": (
                    "Sensor to filter on: 'temperature', 'vibration', or 'pressure'. "
                    "Omit to return all sensors."
                ),
            },
            "window_seconds": {
                "type": "integer",
                "description": "Sliding window size in seconds (1–3600). Default 10.",
                "default": 10,
            },
        },
        "required": ["machine_id"],
    },
)


async def call(arguments: dict, client: httpx.AsyncClient) -> list[TextContent]:
    params: dict = {
        "machine_id": arguments["machine_id"],
        "window_seconds": int(arguments.get("window_seconds", 10)),
    }
    if arguments.get("sensor_type"):
        params["sensor_type"] = arguments["sensor_type"]
    response = await client.get("/stream_window", params=params)
    response.raise_for_status()
    return [TextContent(type="text", text=response.text)]
