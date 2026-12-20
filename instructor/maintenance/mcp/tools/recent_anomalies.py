"""MCP tool: recent_anomalies — anomalies from the equipment-alerts Kafka topic."""

from __future__ import annotations

import httpx
from mcp.types import TextContent, Tool

TOOL_DEF = Tool(
    name="recent_anomalies",
    description=(
        "Return anomalies detected by Flink in the last N hours for a machine. "
        "Reads directly from the equipment-alerts Kafka topic."
    ),
    inputSchema={
        "type": "object",
        "properties": {
            "machine_id": {
                "type": "string",
                "description": "Machine identifier, e.g. 'compressor-01'.",
            },
            "hours": {
                "type": "integer",
                "description": "Look-back window in hours (1–168). Default 24.",
                "default": 24,
            },
        },
        "required": ["machine_id"],
    },
)


async def call(arguments: dict, client: httpx.AsyncClient) -> list[TextContent]:
    response = await client.get(
        "/recent_anomalies",
        params={
            "machine_id": arguments["machine_id"],
            "hours": int(arguments.get("hours", 24)),
        },
    )
    response.raise_for_status()
    return [TextContent(type="text", text=response.text)]
