"""mcp_server/server.py — MCP server that wraps investigator_api as MCP tools.

Transports:
  stdio — default; works with any MCP client (Claude Desktop, etc.).
         Launched as:  python server.py

  SSE   — HTTP Server-Sent Events transport for remote / networked clients.
           Launched as:  python server.py --sse [--host 0.0.0.0] [--port 8000]
           Or via env:   MCP_TRANSPORT=sse  (with optional MCP_HOST / MCP_PORT)

Tools exposed:
  recent_anomalies(machine_id, hours)
      → GET {API}/recent_anomalies?machine_id=...&hours=...

  kafka_stream_window(machine_id, sensor_type, window_seconds)
      → GET {API}/stream_window?machine_id=...&sensor_type=...&window_seconds=...

  kafka_threshold_crossed(machine_id, sensor_type, threshold, window_seconds)
      → GET {API}/threshold_crossed?...

  maintenance_history_lookup(machine_id, operation, ...)
      → SQLite query via dbs/maintenance.sqlite

  run_read_only_query(sql)
      → POST {API}/query  body: {"sql": "..."}

  list_tables()
      → GET {API}/list_tables

  describe_table(table_name)
      → GET {API}/describe_table?table_name=...

Environment:
  INVESTIGATOR_API_URL  — base URL of the running investigator-api service.
                          Defaults to http://localhost:8080.

  # Confluent endpoints forwarded to the MCP server (used by tools that
  # talk directly to Kafka — not needed when all Kafka access goes through
  # investigator-api, but exposed here so clients can override them at
  # runtime without rebuilding the image).
  CONFLUENT_BOOTSTRAP_SERVERS   — e.g. pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
  CONFLUENT_API_KEY             — Kafka API key
  CONFLUENT_API_SECRET          — Kafka API secret
  CONFLUENT_SCHEMA_REGISTRY_URL — Schema Registry base URL
  CONFLUENT_SR_API_KEY          — SR API key
  CONFLUENT_SR_API_SECRET       — SR API secret

  # SSE transport settings (only relevant when MCP_TRANSPORT=sse or --sse)
  MCP_TRANSPORT  — "sse" to enable SSE; anything else (or unset) → stdio
  MCP_HOST       — bind host for SSE server (default: 0.0.0.0)
  MCP_PORT       — bind port for SSE server (default: 8000)
"""

from __future__ import annotations

import contextvars
import os
import argparse
import sys

import httpx
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import TextContent, Tool

# ---------------------------------------------------------------------------
# Configuration — all tunable via environment variables
# ---------------------------------------------------------------------------

INVESTIGATOR_API_URL = os.environ.get(
    "INVESTIGATOR_API_URL", "http://localhost:8080"
).rstrip("/")

# Confluent endpoints — read here so they're available to tools that need
# to reach Kafka directly (or to pass along in responses for debugging).
CONFLUENT_BOOTSTRAP_SERVERS   = os.environ.get("CONFLUENT_BOOTSTRAP_SERVERS", "")
CONFLUENT_API_KEY              = os.environ.get("CONFLUENT_API_KEY", "")
CONFLUENT_API_SECRET           = os.environ.get("CONFLUENT_API_SECRET", "")
CONFLUENT_SCHEMA_REGISTRY_URL  = os.environ.get("CONFLUENT_SCHEMA_REGISTRY_URL", "")
CONFLUENT_SR_API_KEY           = os.environ.get("CONFLUENT_SR_API_KEY", "")
CONFLUENT_SR_API_SECRET        = os.environ.get("CONFLUENT_SR_API_SECRET", "")

# SSE transport settings
MCP_TRANSPORT = os.environ.get("MCP_TRANSPORT", "stdio").lower()
MCP_HOST      = os.environ.get("MCP_HOST", "0.0.0.0")
MCP_PORT      = int(os.environ.get("MCP_PORT", "8000"))

# Ensure the tools package (sibling directory) is importable when server.py
# is run directly (python server.py) rather than as a module.
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from tools import ALL_TOOLS, CALL_MAP  # noqa: E402

server = Server("investigator-api-mcp")

# Per-connection Confluent credentials forwarded from SSE query params.
# Set once in handle_sse; inherited by all tool-call coroutines in that connection.
_confluent_headers: contextvars.ContextVar[dict] = contextvars.ContextVar(
    "confluent_headers", default={}
)


# ---------------------------------------------------------------------------
# Tool registry — delegated to tools/__init__.py
# ---------------------------------------------------------------------------

@server.list_tools()
async def list_tools() -> list[Tool]:
    return ALL_TOOLS


@server.call_tool()
async def call_tool(name: str, arguments: dict) -> list[TextContent]:
    if name not in CALL_MAP:
        return [TextContent(type="text", text=f"Unknown tool: {name!r}")]
    async with httpx.AsyncClient(
        base_url=INVESTIGATOR_API_URL,
        headers=_confluent_headers.get(),
        timeout=30.0,
    ) as client:
        return await CALL_MAP[name](arguments, client)


# ---------------------------------------------------------------------------
# Entry point — stdio (default) or SSE
# ---------------------------------------------------------------------------

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Investigator API MCP server")
    parser.add_argument(
        "--sse",
        action="store_true",
        default=(MCP_TRANSPORT == "sse"),
        help="Run SSE transport instead of stdio (env: MCP_TRANSPORT=sse)",
    )
    parser.add_argument(
        "--host",
        default=MCP_HOST,
        help="Bind host for SSE server (env: MCP_HOST, default: 0.0.0.0)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=MCP_PORT,
        help="Bind port for SSE server (env: MCP_PORT, default: 8000)",
    )
    return parser.parse_args()


async def _run_stdio() -> None:
    async with stdio_server() as (read_stream, write_stream):
        await server.run(
            read_stream,
            write_stream,
            server.create_initialization_options(),
        )


async def _run_sse(host: str, port: int) -> None:
    from mcp.server.sse import SseServerTransport
    from starlette.applications import Starlette
    from starlette.routing import Mount, Route
    import uvicorn

    sse_transport = SseServerTransport("/messages/")

    async def handle_sse(request):
        headers = {}
        qp = request.query_params
        if qp.get("confluent_bootstrap_servers"):
            headers["x-confluent-bootstrap-servers"] = qp["confluent_bootstrap_servers"]
        if qp.get("confluent_api_key"):
            headers["x-confluent-api-key"] = qp["confluent_api_key"]
        if qp.get("confluent_api_secret"):
            headers["x-confluent-api-secret"] = qp["confluent_api_secret"]
        token = _confluent_headers.set(headers)
        try:
            async with sse_transport.connect_sse(
                request.scope, request.receive, request._send
            ) as streams:
                await server.run(
                    streams[0],
                    streams[1],
                    server.create_initialization_options(),
                )
        finally:
            _confluent_headers.reset(token)

    starlette_app = Starlette(
        routes=[
            Route("/sse", endpoint=handle_sse),
            Mount("/messages/", app=sse_transport.handle_post_message),
        ]
    )

    config = uvicorn.Config(starlette_app, host=host, port=port, log_level="info")
    uvicorn_server = uvicorn.Server(config)
    await uvicorn_server.serve()


if __name__ == "__main__":
    import asyncio

    args = _parse_args()
    if args.sse:
        asyncio.run(_run_sse(args.host, args.port))
    else:
        asyncio.run(_run_stdio())
