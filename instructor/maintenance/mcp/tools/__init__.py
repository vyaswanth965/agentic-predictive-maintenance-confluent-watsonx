"""MCP tool registry — imports every tool module and exposes:

  ALL_TOOLS   — list[Tool]              passed to @server.list_tools()
  CALL_MAP    — dict[str, callable]     name → async call(arguments, client)
"""

from __future__ import annotations

from . import (
    describe_table,
    kafka_stream_window,
    kafka_threshold_crossed,
    list_tables,
    maintenance_history_lookup,
    recent_anomalies,
    run_read_only_query,
)

ALL_TOOLS = [
    recent_anomalies.TOOL_DEF,
    kafka_stream_window.TOOL_DEF,
    kafka_threshold_crossed.TOOL_DEF,
    maintenance_history_lookup.TOOL_DEF,
    run_read_only_query.TOOL_DEF,
    list_tables.TOOL_DEF,
    describe_table.TOOL_DEF,
]

CALL_MAP = {
    recent_anomalies.TOOL_DEF.name:           recent_anomalies.call,
    kafka_stream_window.TOOL_DEF.name:        kafka_stream_window.call,
    kafka_threshold_crossed.TOOL_DEF.name:    kafka_threshold_crossed.call,
    maintenance_history_lookup.TOOL_DEF.name: maintenance_history_lookup.call,
    run_read_only_query.TOOL_DEF.name:        run_read_only_query.call,
    list_tables.TOOL_DEF.name:                list_tables.call,
    describe_table.TOOL_DEF.name:             describe_table.call,
}
