"""investigator-api — HTTPS wrapper over the read-only SQL helpers.

Runs inside the Code Engine project and exposes the same logic that the
Orchestrate tools used to run via psycopg directly. Orchestrate's hosted
runtime can't reach a Postgres behind a CE internal URL, so this service
proxies the queries over HTTPS. The DB itself stays internal to the CE
project via `INVESTIGATOR_DATABASE_URL`.

Endpoints:
  GET  /healthz
  GET  /list_tables
  GET  /describe_table?name=...
  POST /query                  body: {"sql": "..."}
  GET  /maintenance_history_for?machine_id=...&days=180
  GET  /recent_incidents?machine_id=...&severity=...&days=180&only_unresolved=false
  GET  /recent_anomalies?machine_id=...&sensor_type=...&hours=24
  GET  /similar_incidents?machine_id=...&sensor_type=...&days=180&limit=3
  GET  /dominant_fix_for?machine_id=...&sensor_type=...&days=180
  GET  /technician_for?machine_id=...

  # Cross-container activity log (DEMO=4: bridge writes, dashboard reads)
  POST /agent_activity         body: arbitrary JSON
  GET  /agent_activity?limit=200

  # Kafka real-time (used by the agent's streaming tools)
  GET  /stream_window?machine_id=...&sensor_type=...&window_seconds=10
  GET  /threshold_crossed?machine_id=...&sensor_type=...&threshold=...&direction=above&lookback_seconds=600

All endpoints return JSON mirroring the original tool return shapes so the
HTTP-client tools can pass the payload through verbatim.
"""

from __future__ import annotations

import json
import os
import re
import time
from typing import Optional

import psycopg
from confluent_kafka import Consumer, KafkaError, TopicPartition
from fastapi import FastAPI, HTTPException, Query, Request
from pydantic import BaseModel

DSN = os.environ.get(
    "INVESTIGATOR_DATABASE_URL",
    "postgresql://investigator_ro:investigator_ro@localhost:5432/maintenance",
)

ROW_CAP = 500
STATEMENT_TIMEOUT_MS = 60_000

SENSOR_TOPIC = "sensor-readings"
ALERTS_TOPIC = "equipment-alerts"
KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("CONFLUENT_BOOTSTRAP_SERVERS", ""),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms":   "PLAIN",
    "sasl.username":     os.getenv("CONFLUENT_API_KEY", ""),
    "sasl.password":     os.getenv("CONFLUENT_API_SECRET", ""),
    "group.id":          f"investigator-api-{os.getpid()}",
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
}

def _kafka_cfg_from_request(request: Request) -> Optional[dict]:
    bs = request.headers.get("x-confluent-bootstrap-servers", "")
    if not bs:
        return None
    return {
        **KAFKA_CONFIG,
        "bootstrap.servers": bs,
        "sasl.username": request.headers.get("x-confluent-api-key", ""),
        "sasl.password": request.headers.get("x-confluent-api-secret", ""),
    }


_TABLE_NAME_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
_FORBIDDEN_RE = re.compile(
    r"\b(insert|update|delete|drop|alter|truncate|grant|revoke|create|copy|"
    r"vacuum|analyze|cluster|reindex|lock|call|do)\b",
    re.IGNORECASE,
)

app = FastAPI(title="investigator-api", version="5.0")


# ---------------------------------------------------------------------------
# Connection helper
# ---------------------------------------------------------------------------
def _run(sql: str, params=None):
    with psycopg.connect(DSN, connect_timeout=5) as conn, conn.cursor() as cur:
        cur.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")
        cur.execute(sql, params or ())
        columns = [d.name for d in (cur.description or [])]
        rows = [list(r) for r in cur.fetchall()]
        return columns, rows


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------
@app.get("/healthz")
def healthz():
    try:
        with psycopg.connect(DSN, connect_timeout=3) as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
        return {"status": "ok"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"db: {exc}")


# ---------------------------------------------------------------------------
# Schema introspection
# ---------------------------------------------------------------------------
@app.get("/list_tables")
def list_tables():
    _, rows = _run(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'public' ORDER BY table_name"
    )
    return {"status": "ok", "tables": [r[0] for r in rows]}


@app.get("/describe_table")
def describe_table(name: str = Query(...)):
    if not _TABLE_NAME_RE.match(name):
        return {"status": "error", "error": f"invalid table name: {name!r}"}
    _, rows = _run(
        "SELECT column_name, data_type, is_nullable, column_default "
        "FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = %s "
        "ORDER BY ordinal_position",
        (name,),
    )
    if not rows:
        return {"status": "error", "error": f"table {name!r} not found"}
    columns = [
        {"name": n, "type": t, "nullable": ny == "YES", "default": d}
        for n, t, ny, d in rows
    ]
    return {"status": "ok", "table": name, "columns": columns}


# ---------------------------------------------------------------------------
# Ad-hoc read-only query
# ---------------------------------------------------------------------------
class QueryBody(BaseModel):
    sql: str


@app.post("/query")
def query(body: QueryBody):
    sql = (body.sql or "").strip().rstrip(";").strip()
    if not sql:
        return {"status": "error", "error": "empty query"}
    if ";" in sql:
        return {"status": "error", "error": "only a single statement is allowed"}
    if not re.match(r"^\s*(select|with)\b", sql, re.IGNORECASE):
        return {"status": "error", "error": "only SELECT or WITH queries are allowed"}
    if _FORBIDDEN_RE.search(sql):
        return {"status": "error", "error": "query contains a forbidden keyword"}
    bounded = sql
    if not re.search(r"\blimit\s+\d+\b", bounded, re.IGNORECASE):
        bounded = f"{bounded} LIMIT {ROW_CAP}"
    try:
        columns, rows = _run(bounded)
    except Exception as exc:
        return {"status": "error", "error": str(exc), "sql": bounded}
    return {
        "status":    "ok",
        "sql":       bounded,
        "columns":   columns,
        "rows":      rows,
        "row_count": len(rows),
        "row_cap":   ROW_CAP,
    }


# ---------------------------------------------------------------------------
# Specialized helpers
# ---------------------------------------------------------------------------
@app.get("/maintenance_history_for")
def maintenance_history_for(machine_id: str, days: int = 180):
    if days <= 0 or days > 3650:
        return {"status": "error", "error": "days must be between 1 and 3650"}
    _, rows = _run(
        "SELECT event_date, event_type, description, technician "
        "FROM maintenance_history "
        "WHERE machine_id = %s AND event_date >= CURRENT_DATE - (%s || ' days')::interval "
        "ORDER BY event_date DESC",
        (machine_id, str(days)),
    )
    history = [
        {"event_date": d.isoformat() if d else None, "event_type": t,
         "description": desc, "technician": tech}
        for d, t, desc, tech in rows
    ]
    return {"status": "ok", "machine_id": machine_id, "days": days,
            "record_count": len(history), "history": history}


@app.get("/recent_incidents")
def recent_incidents(
    machine_id: Optional[str] = None,
    severity: Optional[str] = None,
    days: int = 180,
    only_unresolved: bool = False,
):
    if days <= 0 or days > 3650:
        return {"status": "error", "error": "days must be between 1 and 3650"}
    clauses = ["started_at >= NOW() - (%s || ' days')::interval"]
    params: list = [str(days)]
    if machine_id:
        clauses.append("machine_id = %s")
        params.append(machine_id)
    if severity:
        clauses.append("severity = %s")
        params.append(severity.upper())
    if only_unresolved:
        clauses.append("resolved_at IS NULL")
    sql = (
        "SELECT id, machine_id, started_at, resolved_at, severity, description, root_cause "
        f"FROM incidents WHERE {' AND '.join(clauses)} "
        "ORDER BY started_at DESC LIMIT 200"
    )
    _, rows = _run(sql, params)
    out = []
    for inc_id, m, started, resolved, sev, desc, cause in rows:
        duration = None
        if started and resolved:
            duration = int((resolved - started).total_seconds() // 60)
        out.append({
            "id": inc_id, "machine_id": m,
            "started_at":  started.isoformat() if started else None,
            "resolved_at": resolved.isoformat() if resolved else None,
            "duration_minutes": duration,
            "severity": sev, "description": desc, "root_cause": cause,
            "status": "resolved" if resolved else "ongoing",
        })
    return {"status": "ok", "machine_id": machine_id, "severity": severity,
            "days": days, "row_count": len(out), "incidents": out}


@app.get("/recent_anomalies")
def recent_anomalies(
    request: Request,
    machine_id: Optional[str] = None,
    sensor_type: Optional[str] = None,
    hours: int = 24,
):
    """Return anomalies detected by Flink in the last N hours, derived directly
    from a Kafka tail of `equipment-alerts`. Bounded by Confluent's topic
    retention (typically 7 days)."""
    if hours <= 0 or hours > 168:
        return {"status": "error", "error": "hours must be between 1 and 168"}
    kafka_cfg = _kafka_cfg_from_request(request)
    raw_rows = _tail_topic(ALERTS_TOPIC, hours * 3600,
                           max_messages=500, deadline_seconds=8.0, kafka_cfg=kafka_cfg)

    def _ts(r: dict) -> str:
        return r.get("event_time") or r.get("detected_at") or r.get("timestamp") or ""

    filtered: list[dict] = []
    for r in raw_rows:
        if machine_id and r.get("machine_id") != machine_id:
            continue
        if sensor_type and r.get("sensor_type") != sensor_type:
            continue
        if r.get("is_anomaly") is False:  # defensive — Flink only emits anomalies
            continue
        filtered.append(r)

    filtered.sort(key=_ts, reverse=True)
    out = [
        {"ts": _ts(r) or None,
         "machine_id":   r.get("machine_id"),
         "sensor_type":  r.get("sensor_type"),
         "value":        r.get("value"),
         "unit":         r.get("unit"),
         "anomaly_score": r.get("anomaly_score")}
        for r in filtered
    ]
    return {"status": "ok", "machine_id": machine_id, "sensor_type": sensor_type,
            "hours": hours, "row_count": len(out), "anomalies": out}


@app.get("/similar_incidents")
def similar_incidents(
    machine_id: str,
    sensor_type: str,
    days: int = 180,
    limit: int = 3,
):
    if days <= 0 or days > 3650:
        return {"status": "error", "error": "days must be between 1 and 3650"}
    limit = max(1, min(int(limit), 10))
    keyword = sensor_type.strip().lower()
    synonyms = {"temperature": "temp", "vibration": "vibrat", "pressure": "pressur"}
    kw1 = f"%{keyword}%"
    kw2 = f"%{synonyms.get(keyword, keyword)}%"
    sql = """
        WITH target AS (
            SELECT machine_type FROM machines WHERE machine_id = %(mid)s
        )
        SELECT i.machine_id, i.started_at, i.resolved_at, i.severity,
               i.description, i.root_cause
        FROM incidents i JOIN machines m USING (machine_id)
        WHERE m.machine_type = (SELECT machine_type FROM target)
          AND i.resolved_at IS NOT NULL
          AND i.started_at >= NOW() - (%(days)s || ' days')::interval
          AND (i.description ILIKE %(kw1)s OR i.root_cause ILIKE %(kw1)s
               OR i.description ILIKE %(kw2)s OR i.root_cause ILIKE %(kw2)s)
        ORDER BY i.started_at DESC LIMIT %(lim)s
    """
    _, rows = _run(sql, {"mid": machine_id, "days": str(days),
                         "kw1": kw1, "kw2": kw2, "lim": limit})
    out = []
    for m, started, resolved, sev, desc, cause in rows:
        duration = int((resolved - started).total_seconds() // 60) if started and resolved else None
        out.append({
            "machine_id": m,
            "when": started.isoformat() if started else None,
            "severity": sev, "description": desc, "root_cause": cause,
            "duration_minutes": duration,
        })
    return {"status": "ok", "machine_id": machine_id, "sensor_type": sensor_type,
            "days": days, "match_count": len(out), "incidents": out}


@app.get("/dominant_fix_for")
def dominant_fix_for(
    machine_id: str,
    sensor_type: str,
    days: int = 180,
):
    if days <= 0 or days > 3650:
        return {"status": "error", "error": "days must be between 1 and 3650"}
    _, mtype_rows = _run(
        "SELECT machine_type FROM machines WHERE machine_id = %s", (machine_id,)
    )
    if not mtype_rows:
        return {"status": "error", "error": f"unknown machine_id {machine_id!r}"}
    machine_type = mtype_rows[0][0]
    keyword = sensor_type.strip().lower()
    synonyms = {"temperature": "temp", "vibration": "vibrat", "pressure": "pressur"}
    kw1 = f"%{keyword}%"
    kw2 = f"%{synonyms.get(keyword, keyword)}%"
    base = """
        FROM incidents i JOIN machines m USING (machine_id)
        WHERE m.machine_type = %(mtype)s
          AND i.resolved_at IS NOT NULL
          AND i.started_at >= NOW() - (%(days)s || ' days')::interval
          AND (i.description ILIKE %(kw1)s OR i.root_cause ILIKE %(kw1)s
               OR i.description ILIKE %(kw2)s OR i.root_cause ILIKE %(kw2)s)
    """
    params = {"mtype": machine_type, "days": str(days), "kw1": kw1, "kw2": kw2}
    _, total_rows = _run("SELECT COUNT(*)::int " + base, params)
    total = total_rows[0][0] if total_rows else 0
    _, top_rows = _run(
        "SELECT i.root_cause, COUNT(*)::int AS occ " + base +
        " GROUP BY i.root_cause ORDER BY occ DESC, i.root_cause ASC LIMIT 1",
        params,
    )
    if not top_rows or total == 0:
        return {"status": "ok", "machine_type": machine_type, "sensor_type": sensor_type,
                "window_days": days, "total_resolved": 0, "dominant": None, "confidence": 0.0}
    root_cause, occ = top_rows[0]
    return {
        "status": "ok", "machine_type": machine_type, "sensor_type": sensor_type,
        "window_days": days, "total_resolved": total,
        "dominant": {"root_cause": root_cause, "occurrences": occ},
        "confidence": round(occ / total, 3),
    }


# ---------------------------------------------------------------------------
# Technician lookup (simple per-machine email)
# ---------------------------------------------------------------------------
@app.get("/technician_for")
def technician_for(machine_id: str):
    """Get the assigned technician email for a machine."""
    _, rows = _run(
        "SELECT technician_email FROM machines WHERE machine_id = %s",
        (machine_id,)
    )
    if not rows:
        return {"status": "error", "error": f"unknown machine_id {machine_id!r}"}
    email = rows[0][0]
    return {"status": "ok", "machine_id": machine_id, "technician_email": email}


# ---------------------------------------------------------------------------
# Cross-container agent activity log
#
# In DEMO=4 the bridge consumer (orchestrate/alert_consumer.py) and the app
# run in separate Code Engine containers, so they can't share /tmp. Bridge
# POSTs each entry here; the dashboard tails it via GET. No auth — these
# routes are reachable from the public CE URL.
# ---------------------------------------------------------------------------
@app.post("/agent_activity")
def append_agent_activity(entry: dict):
    """Append a single activity entry. Body is whatever JSON the bridge
    emits today (e.g. {"type": "alert", ...} / {"type": "response", ...})."""
    try:
        with psycopg.connect(DSN, connect_timeout=5) as conn, conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")
            cur.execute(
                "INSERT INTO agent_activity (payload) VALUES (%s::jsonb) RETURNING id",
                (json.dumps(entry),),
            )
            new_id = cur.fetchone()[0]
        return {"status": "ok", "id": new_id}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"db: {exc}")


@app.get("/agent_activity")
def list_agent_activity(limit: int = Query(200, ge=1, le=2000)):
    """Return the most recent N entries, newest first. Default 200."""
    try:
        with psycopg.connect(DSN, connect_timeout=5) as conn, conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")
            cur.execute(
                "SELECT ts, payload FROM agent_activity ORDER BY ts DESC LIMIT %s",
                (limit,),
            )
            rows = cur.fetchall()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"db: {exc}")
    items = [{"ts": ts.isoformat(), "payload": payload} for ts, payload in rows]
    return {"status": "ok", "items": items, "count": len(items)}


@app.delete("/agent_activity")
def clear_agent_activity():
    """Delete all agent activity rows — called by the demo reset button."""
    try:
        with psycopg.connect(DSN, connect_timeout=5) as conn, conn.cursor() as cur:
            cur.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")
            cur.execute("DELETE FROM agent_activity")
            deleted = cur.rowcount
        return {"status": "ok", "deleted": deleted}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"db: {exc}")


# ---------------------------------------------------------------------------
# Kafka tail helpers
#
# Both /stream_window (sensor-readings) and /recent_anomalies (equipment-alerts)
# tail their topic with the same trick: ephemeral consumer group, manual offset
# assignment from `now - lookback`, drain until deadline or max_messages.
# `_tail_topic` is the generic; callers filter the result.
# ---------------------------------------------------------------------------
def _tail_topic(topic: str, lookback_seconds: int,
                max_messages: int = 5000,
                deadline_seconds: float = 3.0,
                kafka_cfg: Optional[dict] = None) -> list[dict]:
    """Return parsed JSON dicts from `topic` covering roughly the last
    `lookback_seconds`. Empty list if Kafka isn't configured or the topic has
    no messages in the window."""
    cfg = kafka_cfg if kafka_cfg is not None else KAFKA_CONFIG
    if not cfg.get("bootstrap.servers"):
        return []
    consumer = Consumer({**cfg, "group.id": f"api-tail-{os.getpid()}-{time.time_ns()}"})
    try:
        cluster_md = consumer.list_topics(topic, timeout=5)
        partitions = list(cluster_md.topics[topic].partitions.keys())
        tps = [TopicPartition(topic, p) for p in partitions]
        cutoff_ms = int((time.time() - lookback_seconds) * 1000)
        offsets = consumer.offsets_for_times(
            [TopicPartition(topic, p, cutoff_ms) for p in partitions], timeout=5
        )
        assign = [TopicPartition(tp.topic, tp.partition, off.offset)
                  for tp, off in zip(tps, offsets) if off.offset >= 0]
        if not assign:
            return []
        consumer.assign(assign)

        out: list[dict] = []
        deadline = time.time() + deadline_seconds
        while time.time() < deadline and len(out) < max_messages:
            msg = consumer.poll(0.3)
            if msg is None:
                break
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    break
                continue
            try:
                raw = msg.value()
                if raw[:1] == b"\x00":
                    raw = raw[5:]
                out.append(json.loads(raw.decode("utf-8")))
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
        return out
    finally:
        consumer.close()


def _consume_window(machine_id: str, sensor_type: Optional[str], window_seconds: int,
                    max_messages: int = 5000,
                    kafka_cfg: Optional[dict] = None) -> list[dict]:
    """sensor-readings tail filtered by machine_id (required) + sensor_type
    (optional). Used by /stream_window and /threshold_crossed."""
    rows = _tail_topic(SENSOR_TOPIC, window_seconds, max_messages=max_messages, kafka_cfg=kafka_cfg)
    return [v for v in rows
            if v.get("machine_id") == machine_id
            and (not sensor_type or v.get("sensor_type") == sensor_type)]


@app.get("/stream_window")
def stream_window(request: Request, machine_id: str, sensor_type: Optional[str] = None, window_seconds: int = 10):
    if window_seconds <= 0 or window_seconds > 3600:
        return {"status": "error", "error": "window_seconds must be 1..3600"}
    rows = _consume_window(machine_id, sensor_type, window_seconds, kafka_cfg=_kafka_cfg_from_request(request))
    if not rows:
        return {"status": "ok", "machine_id": machine_id, "sensor_type": sensor_type,
                "window_seconds": window_seconds, "count": 0}

    by_sensor: dict[str, list[dict]] = {}
    for r in rows:
        by_sensor.setdefault(r["sensor_type"], []).append(r)

    summaries = {}
    for s, vals in by_sensor.items():
        values = [v["value"] for v in vals]
        summaries[s] = {
            "count": len(vals),
            "min":   round(min(values), 4),
            "max":   round(max(values), 4),
            "avg":   round(sum(values) / len(values), 4),
            "unit":  vals[-1].get("unit"),
            "first_ts": vals[0].get("timestamp"),
            "last_ts":  vals[-1].get("timestamp"),
            "last_value": vals[-1].get("value"),
        }
    return {"status": "ok", "machine_id": machine_id,
            "window_seconds": window_seconds, "count": len(rows),
            "summaries": summaries}


@app.get("/threshold_crossed")
def threshold_crossed(request: Request, machine_id: str, sensor_type: str, threshold: float,
                      direction: str = "above", lookback_seconds: int = 600):
    if direction not in ("above", "below"):
        return {"status": "error", "error": "direction must be 'above' or 'below'"}
    if lookback_seconds <= 0 or lookback_seconds > 86400:
        return {"status": "error", "error": "lookback_seconds must be 1..86400"}
    rows = _consume_window(machine_id, sensor_type, lookback_seconds, kafka_cfg=_kafka_cfg_from_request(request))
    rows.sort(key=lambda r: r.get("timestamp") or "")
    for r in rows:
        v = r.get("value")
        if v is None:
            continue
        if (direction == "above" and v > threshold) or (direction == "below" and v < threshold):
            return {"status": "ok", "machine_id": machine_id, "sensor_type": sensor_type,
                    "threshold": threshold, "direction": direction,
                    "crossed": True, "first_crossing_ts": r.get("timestamp"),
                    "value_at_crossing": v, "unit": r.get("unit")}
    return {"status": "ok", "machine_id": machine_id, "sensor_type": sensor_type,
            "threshold": threshold, "direction": direction,
            "crossed": False, "scanned": len(rows)}
