"""MCP tool: kafka_threshold_crossed — first threshold crossing from the Kafka stream."""

from __future__ import annotations

import httpx
from mcp.types import TextContent, Tool

TOOL_DEF = Tool(
    name="kafka_threshold_crossed",
    description=(
        "When did the sensor first cross a threshold? direction ∈ {above, below}. "
        "Use for questions like 'when did vibration first break 4.0 mm/s?'."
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
                "description": "Sensor to check: 'temperature', 'vibration', or 'pressure'.",
            },
            "threshold": {
                "type": "number",
                "description": "Threshold value to test against.",
            },
            "direction": {
                "type": "string",
                "description": "Direction of crossing: 'above' or 'below'. Default 'above'.",
                "default": "above",
            },
            "lookback_seconds": {
                "type": "integer",
                "description": "How far back to search in seconds (1–3600). Default 600.",
                "default": 600,
            },
        },
        "required": ["machine_id", "sensor_type", "threshold"],
    },
)


async def call(arguments: dict, client: httpx.AsyncClient) -> list[TextContent]:
    response = await client.get(
        "/threshold_crossed",
        params={
            "machine_id": arguments["machine_id"],
            "sensor_type": arguments["sensor_type"],
            "threshold": float(arguments["threshold"]),
            "direction": arguments.get("direction", "above"),
            "lookback_seconds": int(arguments.get("lookback_seconds", 600)),
        },
    )
    response.raise_for_status()
    return [TextContent(type="text", text=response.text)]
