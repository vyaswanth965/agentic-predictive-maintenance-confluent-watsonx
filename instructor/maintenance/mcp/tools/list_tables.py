"""MCP tool: list_tables — list tables in the maintenance database."""

from __future__ import annotations

import httpx
from mcp.types import TextContent, Tool

TOOL_DEF = Tool(
    name="list_tables",
    description="Lists the tables available in the maintenance database.",
    inputSchema={
        "type": "object",
        "properties": {},
        "required": [],
    },
)


async def call(arguments: dict, client: httpx.AsyncClient) -> list[TextContent]:
    response = await client.get("/list_tables")
    response.raise_for_status()
    return [TextContent(type="text", text=response.text)]
