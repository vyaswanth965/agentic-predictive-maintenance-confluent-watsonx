"""Orchestrate history tool. One dispatcher (operation=maintenance_history_for
| recent_incidents | similar_incidents | dominant_fix_for | parts_inventory)
backed by a bundled SQLite file shipped alongside this module via
`-p / --package-root`.
"""

from pathlib import Path
import sqlite3
from datetime import datetime, timedelta, timezone
from ibm_watsonx_orchestrate.agent_builder.tools import tool

DB_PATH = Path(__file__).parent / "maintenance.sqlite"


def _rows(sql: str, params=()) -> list[dict]:
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(sql, params).fetchall()]


def _cutoff(days: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()


def _machine_type(machine_id: str) -> str | None:
    r = _rows("SELECT machine_type FROM machines WHERE machine_id = ?", (machine_id,))
    return r[0]["machine_type"] if r else None


def _kw(sensor_type: str) -> tuple[str, str]:
    syn = {"temperature": "temp", "vibration": "vibrat", "pressure": "pressur"}
    k = sensor_type.strip().lower()
    return f"%{k}%", f"%{syn.get(k, k)}%"


@tool(name="maintenance_history_lookup",
      description="Dispatcher over the bundled historical maintenance DB. "
                  "operation ∈ {maintenance_history_for, recent_incidents, similar_incidents, "
                  "dominant_fix_for, parts_inventory}. Extra args are operation-specific.")
def maintenance_history_lookup(
    operation: str,
    machine_id: str | None = None,
    sensor_type: str | None = None,
    days: int = 180,
    limit: int = 3,
    severity: str | None = None,
    only_unresolved: bool = False,
    part_type: str | None = None,
) -> dict:
    op = (operation or "").strip()

    if op == "maintenance_history_for":
        if not machine_id:
            return {"status": "error", "error": "machine_id required"}
        rows = _rows(
            "SELECT event_date, event_type, description, technician FROM maintenance_history "
            "WHERE machine_id = ? AND event_date >= ? ORDER BY event_date DESC",
            (machine_id, _cutoff(days)[:10]),
        )
        return {"status": "ok", "machine_id": machine_id, "days": days,
                "record_count": len(rows), "history": rows}

    if op == "recent_incidents":
        clauses = ["started_at >= ?"]
        params: list = [_cutoff(days)]
        if machine_id:
            clauses.append("machine_id = ?"); params.append(machine_id)
        if severity:
            clauses.append("severity = ?"); params.append(severity.upper())
        if only_unresolved:
            clauses.append("resolved_at IS NULL")
        rows = _rows(
            "SELECT id, machine_id, started_at, resolved_at, severity, description, root_cause "
            f"FROM incidents WHERE {' AND '.join(clauses)} ORDER BY started_at DESC LIMIT 200",
            params,
        )
        return {"status": "ok", "row_count": len(rows), "incidents": rows}

    if op == "similar_incidents":
        if not machine_id or not sensor_type:
            return {"status": "error", "error": "machine_id and sensor_type required"}
        mtype = _machine_type(machine_id)
        if not mtype:
            return {"status": "error", "error": f"unknown machine_id {machine_id!r}"}
        kw1, kw2 = _kw(sensor_type)
        rows = _rows(
            "SELECT i.machine_id, i.started_at, i.resolved_at, i.severity, i.description, i.root_cause "
            "FROM incidents i JOIN machines m USING (machine_id) "
            "WHERE m.machine_type = ? AND i.resolved_at IS NOT NULL AND i.started_at >= ? "
            "  AND (i.description LIKE ? OR i.root_cause LIKE ? OR i.description LIKE ? OR i.root_cause LIKE ?) "
            "ORDER BY i.started_at DESC LIMIT ?",
            (mtype, _cutoff(days), kw1, kw1, kw2, kw2, max(1, min(int(limit), 10))),
        )
        return {"status": "ok", "machine_type": mtype, "sensor_type": sensor_type,
                "match_count": len(rows), "incidents": rows}

    if op == "dominant_fix_for":
        if not machine_id or not sensor_type:
            return {"status": "error", "error": "machine_id and sensor_type required"}
        mtype = _machine_type(machine_id)
        if not mtype:
            return {"status": "error", "error": f"unknown machine_id {machine_id!r}"}
        kw1, kw2 = _kw(sensor_type)
        base_where = (
            "m.machine_type = ? AND i.resolved_at IS NOT NULL AND i.started_at >= ? "
            "AND (i.description LIKE ? OR i.root_cause LIKE ? OR i.description LIKE ? OR i.root_cause LIKE ?)"
        )
        params = (mtype, _cutoff(days), kw1, kw1, kw2, kw2)
        total_row = _rows(
            f"SELECT COUNT(*) AS n FROM incidents i JOIN machines m USING (machine_id) WHERE {base_where}",
            params,
        )
        total = total_row[0]["n"] if total_row else 0
        if total == 0:
            return {"status": "ok", "machine_type": mtype, "sensor_type": sensor_type,
                    "total_resolved": 0, "dominant": None, "confidence": 0.0}
        top = _rows(
            f"SELECT i.root_cause AS root_cause, COUNT(*) AS occ "
            f"FROM incidents i JOIN machines m USING (machine_id) WHERE {base_where} "
            f"GROUP BY i.root_cause ORDER BY occ DESC, i.root_cause ASC LIMIT 1",
            params,
        )
        return {"status": "ok", "machine_type": mtype, "sensor_type": sensor_type,
                "total_resolved": total,
                "dominant": {"root_cause": top[0]["root_cause"], "occurrences": top[0]["occ"]},
                "confidence": round(top[0]["occ"] / total, 3)}

    if op == "parts_inventory":
        clauses = []
        params = []
        if machine_id:
            mtype = _machine_type(machine_id)
            if mtype:
                clauses.append("machine_type = ?"); params.append(mtype)
        if part_type:
            clauses.append("(description LIKE ? OR part_number LIKE ?)")
            params.extend([f"%{part_type}%"] * 2)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = _rows(
            f"SELECT part_number, description, machine_type, quantity, status, lead_time_days "
            f"FROM parts_inventory {where} ORDER BY part_number",
            params,
        )
        return {"status": "ok", "row_count": len(rows), "parts": rows}

    return {"status": "error", "error": f"unknown operation {op!r}"}
