"""Predictive Maintenance dashboard, restyled to IBM Carbon."""

import html
import json
import os
import re
import sys
import time
import uuid
from collections import defaultdict
from datetime import datetime

# When Streamlit is launched as:  streamlit run app/frontend/app.py
# the working directory is lab/, so `from carbon import` would fail.
# Add the directory containing this file to sys.path so that sibling
# modules (carbon.py, chat_server.py) are always importable by short name.
_FRONTEND_DIR = os.path.dirname(os.path.abspath(__file__))
if _FRONTEND_DIR not in sys.path:
    sys.path.insert(0, _FRONTEND_DIR)

import pandas as pd
import streamlit as st
import urllib.request
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv, set_key

from carbon import CSS, DATA_VIZ_COLORS

# Path to lab/.env — three levels up from app/frontend/app.py
ENV_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env")
load_dotenv(ENV_FILE)

st.set_page_config(
    page_title="Predictive Maintenance",
    layout="wide",
    initial_sidebar_state="expanded",
)
st.markdown(CSS, unsafe_allow_html=True)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("CONFLUENT_BOOTSTRAP_SERVERS", ""),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms":   "PLAIN",
    "sasl.username":     os.getenv("CONFLUENT_API_KEY", ""),
    "sasl.password":     os.getenv("CONFLUENT_API_SECRET", ""),
    "group.id":          f"dashboard-{uuid.uuid4().hex[:8]}",
    # `latest` so each fresh dashboard session only sees new traffic — replaying
    # the entire topic on every reload causes minutes of lag in the chart panel.
    # Historical alerts are still visible via the Agent activity panel (which
    # reads from the agent_activity Postgres table, not Kafka).
    "auto.offset.reset":    "latest",
    "max.poll.interval.ms": 600000,
}

SENSOR_TOPIC = "sensor-readings"
ALERTS_TOPIC = "equipment-alerts"

MACHINES = ["compressor-01", "compressor-02", "pump-03", "turbine-04"]
SENSORS = ["temperature", "vibration", "pressure"]
SENSOR_UNITS = {"temperature": "°C", "vibration": "mm/s", "pressure": "psi"}
MACHINE_COLORS = dict(zip(MACHINES, DATA_VIZ_COLORS))

ACTIVITY_LOG = os.getenv("AGENT_ACTIVITY_LOG", "/tmp/agent_activity.log")
ANOMALY_FILE = "/tmp/anomaly_target.json"
MAX_POINTS = 60

# watsonx Orchestrate — env fallbacks (UI input takes priority at runtime).
WO_ORCHESTRATION_ID      = os.getenv("WO_ORCHESTRATION_ID", "").strip()
WO_HOST_URL              = os.getenv("WO_HOST_URL",
                                      "https://us-south.watson-orchestrate.cloud.ibm.com").strip()
WO_CRN                   = os.getenv("WO_CRN", "").strip()
WO_DEPLOYMENT_PLATFORM   = os.getenv("WO_DEPLOYMENT_PLATFORM", "ibmcloud").strip()
WO_INVESTIGATOR_AGENT_ID = os.getenv("WO_INVESTIGATOR_AGENT_ID", "").strip()

# Sidecar HTTP server port for the chat embed. The IBM wxoLoader SDK rejects
# null-origin frames (Streamlit's `components.v1.html` uses srcdoc), so we
# serve the embed HTML at a real origin and iframe-src into it.
# Chat sidecar — bind/host/port. Default port is 8060 because that's a common
# SSH-forwarded port in dev setups. If you're tunneling, make sure this port
# is in your `ssh -L` forward list alongside 8080.
CHAT_SERVER_BIND = os.getenv("CHAT_SERVER_BIND", "127.0.0.1")
CHAT_SERVER_HOST = os.getenv("CHAT_SERVER_HOST", "localhost")
CHAT_SERVER_PORT = int(os.getenv("CHAT_SERVER_PORT", "8060"))

# watsonx Orchestrate REST — maintenance agent (env fallback; UI input takes priority).
WO_INSTANCE             = os.getenv("WO_INSTANCE", "").rstrip("/")
WO_API_KEY              = os.getenv("WO_API_KEY", "").strip()
WO_MAINTENANCE_AGENT_ID = os.getenv("WO_MAINTENANCE_AGENT_ID", "").strip()

# Simulator control plane — set when the CE simulator app is reachable.
SIMULATOR_CONTROL_URL = os.getenv("SIMULATOR_CONTROL_URL", "").rstrip("/")

# investigator-api URL — when set, the dashboard reads agent activity from
# /agent_activity (POSTed by the bridge) instead of tailing /tmp.
INVESTIGATOR_API_URL = os.getenv("INVESTIGATOR_API_URL", "").rstrip("/")

SENSOR_PROFILES = {
    "temperature": {"mean": 72.0,  "std": 2.0},
    "vibration":   {"mean": 3.5,   "std": 0.5},
    "pressure":    {"mean": 150.0, "std": 5.0},
}


# ---------------------------------------------------------------------------
# watsonx Orchestrate embed-script parser
# ---------------------------------------------------------------------------
def _parse_embed_script(script: str) -> dict:
    """Extract wxOConfiguration fields from a pasted <script> block.

    Accepts the raw embed snippet exactly as copied from the Orchestrate UI.
    Returns a dict with keys: orchestration_id, host_url, deployment_platform,
    crn, agent_id.  Missing keys are empty strings.
    """
    def _grab(pattern, default=""):
        m = re.search(pattern, script)
        return m.group(1).strip().strip('"\'') if m else default

    return {
        "orchestration_id":   _grab(r'orchestrationID\s*:\s*["\']([^"\']+)["\']'),
        "host_url":           _grab(r'hostURL\s*:\s*["\']([^"\']+)["\']'),
        "deployment_platform":_grab(r'deploymentPlatform\s*:\s*["\']([^"\']+)["\']', "ibmcloud"),
        "crn":                _grab(r'crn\s*:\s*["\']([^"\']+)["\']'),
        "agent_id":           _grab(r'agentId\s*:\s*["\']([^"\']+)["\']'),
    }


def _build_embed_script() -> str:
    """Reconstruct the wxOConfiguration <script> snippet from .env values.
    Returns an empty string if the required fields are not set.
    """
    oid  = os.getenv("WO_ORCHESTRATION_ID", "").strip()
    host = os.getenv("WO_HOST_URL", "https://us-south.watson-orchestrate.cloud.ibm.com").strip()
    crn  = os.getenv("WO_CRN", "").strip()
    plat = os.getenv("WO_DEPLOYMENT_PLATFORM", "ibmcloud").strip()
    aid  = os.getenv("WO_INVESTIGATOR_AGENT_ID", "").strip()
    if not (oid and crn and aid):
        return ""
    return (
        "<script>\n"
        "  window.wxOConfiguration = {\n"
        f'    orchestrationID: "{oid}",\n'
        f'    hostURL: "{host}",\n'
        '    rootElementID: "root",\n'
        f'    deploymentPlatform: "{plat}",\n'
        f'    crn: "{crn}",\n'
        "    chatOptions: {\n"
        f'        agentId: "{aid}",\n'
        "    }\n"
        "  };\n"
        "  setTimeout(function () {\n"
        "    const script = document.createElement('script');\n"
        "    script.src = `${window.wxOConfiguration.hostURL}/wxochat/wxoLoader.js?embed=true`;\n"
        "    script.addEventListener('load', function () {\n"
        "        wxoLoader.init();\n"
        "    });\n"
        "    document.head.appendChild(script);\n"
        "  }, 0);\n"
        "</script>"
    )


def _get_embed_config() -> dict:
    """Return the active embed config: UI session state wins over env vars.
    Reads env vars fresh on every call so values written to .env after startup
    are picked up without restarting (sidebar calls load_dotenv on every render).
    """
    ui = st.session_state.get("_embed_parsed", {})
    return {
        "orchestration_id":    ui.get("orchestration_id")    or os.getenv("WO_ORCHESTRATION_ID", "").strip(),
        "host_url":            ui.get("host_url")            or os.getenv("WO_HOST_URL", "https://us-south.watson-orchestrate.cloud.ibm.com").strip(),
        "deployment_platform": ui.get("deployment_platform") or os.getenv("WO_DEPLOYMENT_PLATFORM", "ibmcloud").strip(),
        "crn":                 ui.get("crn")                 or os.getenv("WO_CRN", "").strip(),
        "agent_id":            ui.get("agent_id")            or os.getenv("WO_INVESTIGATOR_AGENT_ID", "").strip(),
    }


def _get_maintenance_agent_id() -> str:
    """Return the active maintenance agent ID: UI input wins over env var."""
    return st.session_state.get("maintenance_agent_id_input", "").strip() or WO_MAINTENANCE_AGENT_ID


# ---------------------------------------------------------------------------
# Session state + reset
# ---------------------------------------------------------------------------
_RESET_KEYS = (
    "sensor_data", "alerts", "readings_count", "anomaly_count",
    "selected_machine", "demo_alerts_fired", "stream_stopped",
)


def _post_simulator_action(action: str) -> bool:
    """Best-effort POST to the deployed simulator's /control endpoint. Returns
    True if the call succeeded with 2xx, False otherwise."""
    if not SIMULATOR_CONTROL_URL:
        return False
    try:
        req = urllib.request.Request(
            f"{SIMULATOR_CONTROL_URL}/control",
            data=json.dumps({"action": action}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=4) as resp:
            return 200 <= resp.status < 300
    except Exception:
        return False


def _reset_state(clear_tmp_files: bool = True) -> None:
    """Clear all dashboard state. Safe to call mid-session.

    - Wipes all session state keys
    - Deletes /tmp/anomaly_target.json and /tmp/agent_activity.log
    - Calls DELETE /agent_activity on the investigator-api when deployed
    - Rebuilds required session state defaults
    """
    # Wipe all session state
    for key in list(st.session_state.keys()):
        st.session_state.pop(key, None)
    # Rebuild defaults the rest of the app depends on.
    st.session_state.sensor_data = defaultdict(lambda: defaultdict(list))
    st.session_state.alerts = []
    st.session_state.readings_count = 0
    st.session_state.anomaly_count = 0
    st.session_state.selected_machine = None
    st.session_state.stream_stopped = True
    if clear_tmp_files:
        for path in (ANOMALY_FILE, ACTIVITY_LOG):
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
    # Clear remote agent activity log when investigator-api is available
    investigator_url = os.getenv("INVESTIGATOR_API_URL", "").rstrip("/")
    if investigator_url:
        try:
            req = urllib.request.Request(
                f"{investigator_url}/agent_activity",
                method="DELETE",
            )
            with urllib.request.urlopen(req, timeout=5):
                pass
        except Exception:
            pass


# RESET=1 (or any truthy value) wipes persisted tmp files + session state on
# process start. Useful when relaunching the app mid-session.
if os.getenv("RESET", "").lower() in ("1", "true", "yes", "on"):
    if "_reset_applied" not in st.session_state:
        _reset_state(clear_tmp_files=True)
        st.session_state._reset_applied = True

if "sensor_data" not in st.session_state:
    st.session_state.sensor_data = defaultdict(lambda: defaultdict(list))
if "alerts" not in st.session_state:
    st.session_state.alerts = []
if "readings_count" not in st.session_state:
    st.session_state.readings_count = 0
if "anomaly_count" not in st.session_state:
    st.session_state.anomaly_count = 0
if "selected_machine" not in st.session_state:
    st.session_state.selected_machine = None
if "stream_stopped" not in st.session_state:
    st.session_state.stream_stopped = True


# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------
@st.cache_resource
def get_consumer():
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe([SENSOR_TOPIC, ALERTS_TOPIC])
    return consumer


def poll_messages(max_messages=30):
    # Honor the dashboard Stop-stream toggle — freezes the dashboard view
    # (the upstream simulator is also told to stop via _post_simulator_action).
    if st.session_state.get("stream_stopped"):
        return []

    # max_messages=30 with timeout=0.02 caps each tick at ~0.6s blocking.
    # Sized for sleep(2) simulator rate: 4 machines × 3 sensors = 12 msg/2s.
    # Larger batches/timeouts cause the @st.fragment(run_every=2) loop to
    # stack up, leading to multi-minute UI lag.
    consumer = get_consumer()
    out = []
    for _ in range(max_messages):
        msg = consumer.poll(timeout=0.02)
        if msg is None:
            break
        if msg.error():
            if msg.error().code() not in (KafkaError._PARTITION_EOF, KafkaError.UNKNOWN_TOPIC_OR_PART):
                st.error(f"Kafka error: {msg.error()}")
            continue
        try:
            raw = msg.value()
            if raw[:1] == b"\x00":
                raw = raw[5:]
            value = json.loads(raw.decode("utf-8"))
            value["_topic"] = msg.topic()
            out.append(value)
        except (json.JSONDecodeError, UnicodeDecodeError):
            continue
    return out


# ---------------------------------------------------------------------------
# watsonx Orchestrate triage dispatch
# Agent ID is read at call time from session state (UI input) or env var,
# so it works before the process starts and updates live when pasted in.
# ---------------------------------------------------------------------------
import threading
import urllib.error
import urllib.parse

IAM_TOKEN_URL = "https://iam.cloud.ibm.com/identity/token"
_token_lock  = threading.Lock()
_token_cache = {"token": None, "expires_at": 0.0}
_triage_inflight: set[str] = set()
_triage_inflight_lock = threading.Lock()


def _get_bearer_token() -> str:
    with _token_lock:
        now = time.time()
        cached = _token_cache["token"]
        if cached and _token_cache["expires_at"] - 60 > now:
            return cached
        data = urllib.parse.urlencode({
            "grant_type": "urn:ibm:params:oauth:grant-type:apikey",
            "apikey":     os.getenv("WO_API_KEY", "").strip(),
        }).encode()
        req = urllib.request.Request(
            IAM_TOKEN_URL, data=data,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = json.loads(resp.read().decode())
        _token_cache["token"] = body["access_token"]
        _token_cache["expires_at"] = now + body.get("expires_in", 3600)
        return _token_cache["token"]


def _append_activity_line(entry: dict) -> None:
    entry["ts"] = datetime.now().isoformat(timespec="seconds")
    try:
        with open(ACTIVITY_LOG, "a") as f:
            f.write(json.dumps(entry) + "\n")
    except OSError:
        pass


def _invoke_triage_worker(alert: dict, alert_key: str, agent_id: str) -> None:
    try:
        token = _get_bearer_token()
        url   = f"{os.getenv('WO_INSTANCE', '').rstrip('/')}/v1/orchestrate/{agent_id}/chat/completions"
        payload = json.dumps({
            "messages":    [{"role": "user", "content": json.dumps(alert)}],
            "stream":      False,
            "temperature": 0.2,
            "max_tokens":  1500,
        }).encode()
        req = urllib.request.Request(
            url, data=payload,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=180) as resp:
            body = json.loads(resp.read().decode())
        choices = body.get("choices") or []
        content = ((choices[0].get("message") or {}).get("content") or "") if choices else ""
        _append_activity_line({
            "type": "response", "machine_id": alert.get("machine_id"),
            "text": content or json.dumps(body)[:2000],
        })
    except urllib.error.HTTPError as exc:
        _append_activity_line({
            "type": "response", "machine_id": alert.get("machine_id"),
            "text": f"ERROR: HTTP {exc.code}: {exc.read().decode(errors='replace')[:500]}",
        })
    except Exception as exc:
        _append_activity_line({
            "type": "response", "machine_id": alert.get("machine_id"),
            "text": f"ERROR: {exc}",
        })
    finally:
        with _triage_inflight_lock:
            _triage_inflight.discard(alert_key)


def dispatch_triage(alert: dict) -> None:
    """Fire-and-forget maintenance agent call. No-op if agent ID or credentials not set."""
    agent_id = _get_maintenance_agent_id()
    wo_instance = os.getenv("WO_INSTANCE", "").rstrip("/")
    wo_api_key  = os.getenv("WO_API_KEY", "").strip()
    if not agent_id or not wo_instance or not wo_api_key:
        return
    key = f"{alert.get('machine_id')}:{alert.get('sensor_type')}:{alert.get('timestamp') or alert.get('anomaly_score')}"
    with _triage_inflight_lock:
        if key in _triage_inflight:
            return
        _triage_inflight.add(key)
    _append_activity_line({"type": "alert", "alert": alert})
    threading.Thread(target=_invoke_triage_worker, args=(alert, key, agent_id), daemon=True).start()


# ---------------------------------------------------------------------------
# Anomaly injection — persists a LIST of active injections in /tmp/anomaly_target.json
# Upsert keyed by (machine_id, sensor_type). Multiple machines can be injected
# simultaneously.
# ---------------------------------------------------------------------------
def load_anomaly_targets() -> list[dict]:
    if not os.path.exists(ANOMALY_FILE):
        return []
    try:
        with open(ANOMALY_FILE, "r") as f:
            data = json.load(f)
    except (json.JSONDecodeError, OSError):
        return []
    if isinstance(data, list):
        return [t for t in data if isinstance(t, dict)]
    if isinstance(data, dict):  # legacy single-target format
        return [data]
    return []


def _write_targets(targets: list[dict]) -> None:
    if not targets:
        try:
            os.remove(ANOMALY_FILE)
        except FileNotFoundError:
            pass
        return
    with open(ANOMALY_FILE, "w") as f:
        json.dump(targets, f)


def inject_anomaly(machine_id: str, sensor_type: str, intensity: float = 3.0) -> None:
    targets = [
        t for t in load_anomaly_targets()
        if not (t.get("machine_id") == machine_id and t.get("sensor_type") == sensor_type)
    ]
    targets.append({
        "machine_id":  machine_id,
        "sensor_type": sensor_type,
        "start_time":  time.time(),
        "intensity":   intensity,
    })
    _write_targets(targets)


def remove_anomaly(machine_id: str, sensor_type: str) -> None:
    _write_targets([
        t for t in load_anomaly_targets()
        if not (t.get("machine_id") == machine_id and t.get("sensor_type") == sensor_type)
    ])


def clear_all_anomalies() -> None:
    _write_targets([])


# ---------------------------------------------------------------------------
# Agent activity log (produced by bridge/alert_consumer.py or dispatch_triage)
# ---------------------------------------------------------------------------
# Cached at 2s TTL so the @st.fragment(run_every=2) cycle doesn't re-fetch on
# every tick when nothing has changed. Lowers per-tick render cost noticeably.
@st.cache_data(ttl=1)
def read_activity_log(limit: int = 40) -> list[dict]:
    # The bridge consumer runs in its own CE container and POSTs to
    # investigator-api — read it back over HTTP. Keep the /tmp path as a
    # fallback for local runs and for when the API is unreachable.
    if INVESTIGATOR_API_URL:
        try:
            url = f"{INVESTIGATOR_API_URL}/agent_activity?limit={int(limit)}"
            # 1.5s timeout — investigator-api is in the same CE project so
            # responses are usually <100ms. A 3s timeout would let one slow
            # round-trip stack up the run_every=2 fragment loop.
            with urllib.request.urlopen(url, timeout=1.5) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            items = body.get("items") or []
            # API returns newest-first; flip to oldest-first to match the
            # tail-of-file ordering the rest of the dashboard expects.
            return [it.get("payload") or {} for it in reversed(items)]
        except Exception:
            pass  # fall through to /tmp tail

    if not os.path.exists(ACTIVITY_LOG):
        return []
    try:
        with open(ACTIVITY_LOG, "r") as f:
            lines = f.readlines()[-limit:]
    except OSError:
        return []
    out = []
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return out


# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------
def build_sensor_chart_data(sensor_type):
    selected = st.session_state.get("selected_machine")
    machines = [selected] if selected else MACHINES
    frames = {}
    for machine in machines:
        readings = st.session_state.sensor_data.get(machine, {}).get(sensor_type, [])
        if readings:
            df = pd.DataFrame(readings[-MAX_POINTS:])
            df["time"] = pd.to_datetime(df["time"])
            df = df.set_index("time")
            frames[machine] = df["value"]
    if not frames:
        return None
    # Outer-join machines onto a single time index. Machines tick at slightly
    # different timestamps, so pandas fills missing cells with NaN — Vega-Lite
    # then prints "Infinite extent" warnings for columns whose visible window
    # happens to be all-NaN. Forward-fill (and back-fill for leading gaps)
    # so every column has finite values across the window.
    combined = pd.DataFrame(frames).sort_index()
    combined = combined.ffill().bfill()
    return combined


def render_sensor_charts():
    for sensor in SENSORS:
        chart_data = build_sensor_chart_data(sensor)
        if chart_data is None or chart_data.empty:
            continue
        unit = SENSOR_UNITS[sensor]
        st.markdown(f"<h5>{sensor.capitalize()} <span class='cds-caption'>({unit})</span></h5>",
                    unsafe_allow_html=True)
        colors = [MACHINE_COLORS[m] for m in chart_data.columns]
        st.line_chart(chart_data, color=colors, height=180)


def _machine_latest_values(machine: str) -> str:
    data = st.session_state.sensor_data.get(machine, {})
    vals = []
    for sensor in SENSORS:
        readings = data.get(sensor, [])
        if readings:
            v = readings[-1]["value"]
            u = SENSOR_UNITS[sensor]
            vals.append(f"{sensor[:4]} {v:.1f}{u}")
    return "  ·  ".join(vals) if vals else "waiting..."


def _machine_status_html(machine: str) -> str:
    """Build the status-chip + live-values block for one machine."""
    now = time.time()
    has_alert = any(
        a.get("machine_id") == machine
        and now - a.get("_received_at", 0) < 90
        for a in st.session_state.alerts[-5:]
    )
    status = "alert" if has_alert else "ok"
    label = "Alert" if has_alert else "OK"
    return (
        f'<div class="cds-machine-status {status}">'
        f'  <div class="cds-machine-header">'
        f'    <span class="cds-status-chip {status}">{label}</span>'
        f'    <span class="cds-machine-ref">{html.escape(machine)}</span>'
        f'  </div>'
        f'  <span class="cds-machine-values">{html.escape(_machine_latest_values(machine))}</span>'
        f'</div>'
    )


def render_machine_filter() -> dict[str, "st.delta_generator.DeltaGenerator"]:
    """Render the vertical machine selector ONCE.

    Buttons are widgets and must be rendered outside any fragment that writes
    to an external container. Status blocks are plain HTML so we can point
    placeholders at them and have the fragment redraw them each tick.

    Returns a mapping of machine_id -> placeholder, so the fragment can
    update each machine's live values without touching the buttons.
    """
    selected = st.session_state.selected_machine
    placeholders: dict = {}

    # 'All machines' row — no status block underneath.
    all_btn_type = "secondary" if selected else "primary"
    if st.button(
        "All machines",
        key="filter_all",
        use_container_width=True,
        type=all_btn_type,
    ):
        st.session_state.selected_machine = None
        st.rerun()

    for machine in MACHINES:
        is_selected = selected == machine
        if st.button(
            machine,
            key=f"filter_{machine}",
            use_container_width=True,
            type="primary" if is_selected else "secondary",
        ):
            st.session_state.selected_machine = None if is_selected else machine
            st.rerun()
        placeholder = st.empty()
        # Initial paint so the block isn't blank on first render.
        placeholder.markdown(_machine_status_html(machine), unsafe_allow_html=True)
        placeholders[machine] = placeholder

    return placeholders


def refresh_machine_status(placeholders: dict) -> None:
    """Redraw every machine's live values block. Safe to call from a fragment."""
    for machine, placeholder in placeholders.items():
        placeholder.markdown(_machine_status_html(machine), unsafe_allow_html=True)


def render_agent_log():
    entries = read_activity_log(limit=40)
    if not entries:
        st.markdown(
            '<div class="cds-card cds-log cds-log-detail">Waiting for anomaly alerts...</div>',
            unsafe_allow_html=True,
        )
        return
    lines = []
    for entry in entries[-40:]:
        kind = entry.get("type", "detail")
        ts = entry.get("ts", "")
        if kind == "alert":
            a = entry.get("alert", {})
            lines.append(
                f'<div class="cds-log cds-log-alert">[{ts}] ALERT '
                f'{html.escape(str(a.get("machine_id", "?")))} / '
                f'{html.escape(str(a.get("sensor_type", "?")))} '
                f'score={a.get("anomaly_score", "?")}</div>'
            )
        elif kind == "response":
            snippet = (entry.get("text") or "").splitlines()
            for line in snippet[:8]:
                lines.append(
                    f'<div class="cds-log cds-log-detail">{html.escape(line)}</div>'
                )
            lines.append('<div class="cds-log-separator"></div>')
        else:
            lines.append(
                f'<div class="cds-log cds-log-detail">{html.escape(json.dumps(entry))}</div>'
            )
    st.markdown(
        '<div class="cds-card">' + "".join(lines) + "</div>",
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Masthead + layout
# ---------------------------------------------------------------------------
st.markdown(
    '<div class="cds-masthead">'
    '<span class="cds-wordmark">Predictive Maintenance</span>'
    '<span class="cds-status-pill">Orchestrate online</span>'
    '</div>',
    unsafe_allow_html=True,
)
st.markdown(
    '<div class="cds-caption">Confluent Cloud &nbsp;·&nbsp; Flink SQL &nbsp;·&nbsp; watsonx Orchestrate</div>',
    unsafe_allow_html=True,
)

with st.sidebar:
    # Re-read .env on every sidebar render so credentials added after startup
    # are picked up without restarting Streamlit.
    load_dotenv(ENV_FILE, override=True)

    # ── Step 1: Maintenance agent ────────────────────────────────────────────
    st.markdown("#### Step 1 — Maintenance agent")
    st.caption("Paste your WO_MAINTENANCE_AGENT_ID. Alerts will invoke this agent.")
    st.text_input(
        "Maintenance agent ID",
        key="maintenance_agent_id_input",
        value=os.getenv("WO_MAINTENANCE_AGENT_ID", "").strip(),
        placeholder="xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
        label_visibility="collapsed",
    )
    # Write the pasted value back to .env so alert_consumer.py (a separate
    # process) can pick it up via its load_dotenv(override=True) re-read.
    _pasted_id = st.session_state.get("maintenance_agent_id_input", "").strip()
    if _pasted_id and _pasted_id != os.getenv("WO_MAINTENANCE_AGENT_ID", ""):
        set_key(ENV_FILE, "WO_MAINTENANCE_AGENT_ID", _pasted_id)
        os.environ["WO_MAINTENANCE_AGENT_ID"] = _pasted_id
    _triage_ready = bool(_get_maintenance_agent_id() and os.getenv("WO_INSTANCE", "").strip() and os.getenv("WO_API_KEY", "").strip())
    st.markdown(
        f'<span class="cds-tag{"" if not _triage_ready else " ok"}">{"✓ Maintenance ready" if _triage_ready else "⚠ Set WO_INSTANCE + WO_API_KEY in .env"}</span>',
        unsafe_allow_html=True,
    )

    # ── Step 2: Investigator chat embed ──────────────────────────────────────
    st.markdown("<hr>", unsafe_allow_html=True)
    st.markdown("#### Step 2 — Investigator chat")
    st.caption("Paste the embed `<script>` snippet from the Orchestrate UI.")
    _embed_script_default = _build_embed_script()
    _embed_input = st.text_area(
        "Embed script",
        key="embed_script_input",
        value=_embed_script_default,
        height=120,
        placeholder="<script>\n  window.wxOConfiguration = { ... }\n  ...\n</script>",
        label_visibility="collapsed",
    )
    _embed_parsed = _parse_embed_script(_embed_input) if _embed_input.strip() else {}
    _prev_parsed  = st.session_state.get("_embed_parsed", {})
    if _embed_parsed != _prev_parsed:
        st.session_state["_embed_parsed"] = _embed_parsed
        # Persist parsed embed values back to .env so they survive restarts.
        if _embed_parsed.get("orchestration_id"):
            set_key(ENV_FILE, "WO_ORCHESTRATION_ID", _embed_parsed["orchestration_id"])
            os.environ["WO_ORCHESTRATION_ID"] = _embed_parsed["orchestration_id"]
        if _embed_parsed.get("host_url"):
            set_key(ENV_FILE, "WO_HOST_URL", _embed_parsed["host_url"])
            os.environ["WO_HOST_URL"] = _embed_parsed["host_url"]
        if _embed_parsed.get("crn"):
            set_key(ENV_FILE, "WO_CRN", _embed_parsed["crn"])
            os.environ["WO_CRN"] = _embed_parsed["crn"]
        if _embed_parsed.get("deployment_platform"):
            set_key(ENV_FILE, "WO_DEPLOYMENT_PLATFORM", _embed_parsed["deployment_platform"])
            os.environ["WO_DEPLOYMENT_PLATFORM"] = _embed_parsed["deployment_platform"]
        if _embed_parsed.get("agent_id"):
            set_key(ENV_FILE, "WO_INVESTIGATOR_AGENT_ID", _embed_parsed["agent_id"])
            os.environ["WO_INVESTIGATOR_AGENT_ID"] = _embed_parsed["agent_id"]
        # Clear the cached chat server so it restarts with the new config.
        # Guard against the first render where _start_chat_server isn't
        # defined yet (sidebar runs before the function definition).
        try:
            _start_chat_server.clear()
        except NameError:
            pass
        st.rerun()
    _cfg = _get_embed_config()
    _embed_ready = bool(_cfg["orchestration_id"] and _cfg["crn"] and _cfg["agent_id"])
    st.markdown(
        f'<span class="cds-tag{"" if not _embed_ready else " ok"}">{"✓ Chat ready" if _embed_ready else "Paste embed script above"}</span>',
        unsafe_allow_html=True,
    )

    # ── Demo controls ────────────────────────────────────────────────────────
    st.markdown("<hr>", unsafe_allow_html=True)
    st.markdown("#### Demo controls")
    target_machine = st.selectbox("Machine", MACHINES)
    target_sensor  = st.selectbox("Sensor", SENSORS)
    intensity = st.slider("Intensity", 1.0, 5.0, 5.0, 1.0)
    col1, col2 = st.columns(2)
    with col1:
        if st.button("Inject", use_container_width=True):
            inject_anomaly(target_machine, target_sensor, intensity)
            st.rerun()
    with col2:
        if st.button("Clear all", use_container_width=True):
            clear_all_anomalies()
            st.rerun()

    _stream_stopped = bool(st.session_state.get("stream_stopped"))
    _stream_label = "Start stream" if _stream_stopped else "Stop stream"
    if st.button(_stream_label, use_container_width=True,
                 type="primary" if _stream_stopped else "secondary"):
        if _stream_stopped:
            st.session_state.stream_stopped = False
            _post_simulator_action("start")  # no-op when SIMULATOR_CONTROL_URL is unset
        else:
            st.session_state.stream_stopped = True
            _post_simulator_action("stop")
        st.rerun()

    if st.button("Reset demo", use_container_width=True):
        _reset_state(clear_tmp_files=True)
        st.rerun()

    # Active injections (grows as you inject more machines/sensors).
    _active = sorted(
        load_anomaly_targets(),
        key=lambda t: t.get("start_time", 0.0),
        reverse=True,
    )
    st.markdown("<hr>", unsafe_allow_html=True)
    st.markdown("#### Active injections")
    if not _active:
        st.markdown(
            '<div class="cds-log cds-log-detail">None active.</div>',
            unsafe_allow_html=True,
        )
    else:
        for _t in _active:
            _m = _t.get("machine_id", "?")
            _s = _t.get("sensor_type", "?")
            _i = float(_t.get("intensity", 0.0))
            _elapsed = max(0, int(time.time() - _t.get("start_time", time.time())))
            info_col, btn_col = st.columns([5, 1])
            with info_col:
                st.markdown(
                    f'<div class="cds-log" style="margin:4px 0;">'
                    f'<strong>{html.escape(_m)}</strong> · {html.escape(_s)}'
                    f'<br><span class="cds-log-detail" style="padding-left:0;">'
                    f'×{_i:.0f}  ·  {_elapsed}s ago</span>'
                    f'</div>',
                    unsafe_allow_html=True,
                )
            with btn_col:
                if st.button("×", key=f"rm_{_m}_{_s}", help=f"Stop injecting {_m} / {_s}"):
                    remove_anomaly(_m, _s)
                    st.rerun()

    st.markdown("<hr>", unsafe_allow_html=True)
    st.markdown("#### Pipeline")
    st.metric("Readings", f"{st.session_state.readings_count:,}")
    st.metric("Anomalies", st.session_state.anomaly_count)
    _count = len(_active)
    if _count:
        plural = "injection" if _count == 1 else "injections"
        st.markdown(
            f'<span class="cds-tag err">{_count} active {plural}</span>',
            unsafe_allow_html=True,
        )
    else:
        st.markdown('<span class="cds-tag">Normal operation</span>',
                    unsafe_allow_html=True)

col_filter, col_charts, col_agent = st.columns([1, 3, 2])

# Machine filter: buttons (widgets) are rendered outside the fragment; status
# blocks under each button are st.markdown placeholders the fragment redraws
# every tick so temp / vibration / pressure values stay fresh.
with col_filter:
    st.markdown("<h5>Machines</h5>", unsafe_allow_html=True)
    machine_status_placeholders = render_machine_filter()

with col_charts:
    charts_header_placeholder = st.empty()
    charts_placeholder = st.empty()

with col_agent:
    st.markdown("<h5>Agent activity</h5>", unsafe_allow_html=True)
    agent_log_placeholder = st.empty()


# ---------------------------------------------------------------------------
# Live refresh — charts, machine-status values, and agent log (no widgets)
# ---------------------------------------------------------------------------
@st.fragment(run_every=1)
def live_data():
    messages = poll_messages()
    for msg in messages:
        if msg["_topic"] == SENSOR_TOPIC:
            st.session_state.readings_count += 1
            machine = msg.get("machine_id", "unknown")
            sensor = msg.get("sensor_type", "unknown")
            data_list = st.session_state.sensor_data[machine][sensor]
            data_list.append({
                "time":  msg.get("timestamp", datetime.now().isoformat()),
                "value": msg.get("value", 0),
            })
            if len(data_list) > MAX_POINTS:
                st.session_state.sensor_data[machine][sensor] = data_list[-MAX_POINTS:]
        elif msg["_topic"] == ALERTS_TOPIC:
            st.session_state.anomaly_count += 1
            msg["_received_at"] = time.time()
            st.session_state.alerts.append(msg)
            dispatch_triage(msg)

    refresh_machine_status(machine_status_placeholders)

    with charts_header_placeholder.container():
        selected = st.session_state.get("selected_machine")
        label = selected if selected else "All machines"
        st.markdown(
            f"<h5>Sensor readings "
            f"<span class='cds-caption'>· {html.escape(label)}</span></h5>",
            unsafe_allow_html=True,
        )
    with charts_placeholder.container():
        render_sensor_charts()
    with agent_log_placeholder.container():
        render_agent_log()


live_data()


# ---------------------------------------------------------------------------
# watsonx Orchestrate chat embed (official IBM widget, loaded into an iframe)
# Rendered only when env is fully configured.
# ---------------------------------------------------------------------------
# If CHAT_URL is set (Code Engine mode: Caddy proxies /chat.html to the
# internal 8060 sidecar, so the iframe uses a relative same-origin path),
# prefer it. Otherwise fall back to the direct localhost URL for local dev.
_CHAT_URL_OVERRIDE = os.getenv("CHAT_URL", "").strip()


# _active_chat_server holds the running ThreadingHTTPServer so we can shut it
# down before rebinding when the embed config changes.
_active_chat_server: list = []  # list used as mutable cell (avoids global)


@st.cache_resource
def _start_chat_server():
    """Start (or restart) the chat sidecar with the current embed config.

    Reads config from session state (UI paste) falling back to env vars.
    Cached — cleared by the sidebar when the embed script changes, causing
    this to re-run with the new agent ID on the next render.
    """
    import chat_server as _cs

    # Shut down any previous server instance before rebinding the port.
    if _active_chat_server:
        try:
            _active_chat_server[0].shutdown()
        except Exception:
            pass
        _active_chat_server.clear()

    cfg = _get_embed_config()
    server, _ = _cs.start(
        host=CHAT_SERVER_BIND,
        port=CHAT_SERVER_PORT,
        orchestration_id=cfg["orchestration_id"],
        host_url=cfg["host_url"],
        deployment_platform=cfg["deployment_platform"],
        crn=cfg["crn"],
        agent_id=cfg["agent_id"],
    )
    _active_chat_server.append(server)

    if _CHAT_URL_OVERRIDE:
        sep = "&" if "?" in _CHAT_URL_OVERRIDE else "?"
        return f"{_CHAT_URL_OVERRIDE}{sep}v={int(time.time())}"
    return f"http://{CHAT_SERVER_HOST}:{CHAT_SERVER_PORT}/chat.html?v={int(time.time())}"


def render_orchestrate_embed() -> None:
    cfg = _get_embed_config()
    if not (cfg["orchestration_id"] and cfg["crn"] and cfg["agent_id"]):
        # Widget not yet configured — sidebar already shows the prompt.
        return

    try:
        chat_url = _start_chat_server()
    except OSError as exc:
        st.markdown("<hr>", unsafe_allow_html=True)
        st.markdown("<h5>Investigator chat</h5>", unsafe_allow_html=True)
        st.error(
            f"Couldn't bind chat sidecar on {CHAT_SERVER_BIND}:{CHAT_SERVER_PORT}: {exc}. "
            "Change CHAT_SERVER_PORT in .env (and free the conflicting port)."
        )
        return

    st.iframe(chat_url, height=640)


render_orchestrate_embed()
