"""MCP tool: run_read_only_query — read-only SQL SELECT against the maintenance database.

Alias of run_query; kept here under the Orchestrate tool name for consistency.
"""

from __future__ import annotations

import httpx
from mcp.types import TextContent, Tool

TOOL_DEF = Tool(
    name="run_read_only_query",
    description=(
        "Execute a read-only SQL SELECT (or WITH) query against the maintenance "
        "database. Only SELECT/WITH are allowed; DML is blocked."
    ),
    inputSchema={
        "type": "object",
        "properties": {
            "sql": {
                "type": "string",
                "description": "SQL query string (SELECT or WITH … SELECT).",
            },
        },
        "required": ["sql"],
    },
)


async def call(arguments: dict, client: httpx.AsyncClient) -> list[TextContent]:
    response = await client.post("/query", json={"sql": arguments["sql"]})
    response.raise_for_status()
    return [TextContent(type="text", text=response.text)]
