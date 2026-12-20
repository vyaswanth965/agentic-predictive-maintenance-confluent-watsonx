"""MCP tool: describe_table — describe a table's columns in the maintenance database."""

from __future__ import annotations

import httpx
from mcp.types import TextContent, Tool

TOOL_DEF = Tool(
    name="describe_table",
    description="Returns column names and types for a table in the maintenance database.",
    inputSchema={
        "type": "object",
        "properties": {
            "name": {
                "type": "string",
                "description": "Table name to describe.",
            },
        },
        "required": ["name"],
    },
)


async def call(arguments: dict, client: httpx.AsyncClient) -> list[TextContent]:
    response = await client.get("/describe_table", params={"name": arguments["name"]})
    response.raise_for_status()
    return [TextContent(type="text", text=response.text)]
