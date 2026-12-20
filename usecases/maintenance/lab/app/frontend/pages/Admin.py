"""Admin control panel for the Code Engine deployment.

Accessible at /Admin (Streamlit multipage convention). No auth — keep the URL
internal or put a reverse proxy in front of it for production.

Provides:
  - Simulator on/off toggle (POSTs /control to the simulator CE app)
  - Health panel (DB, investigator-api, Confluent, Orchestrate)
  - Reset demo (wipes /tmp state + session_state + DB seed re-run if available)
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict

import streamlit as st
from dotenv import load_dotenv

load_dotenv()

# Import the Carbon CSS so the admin page matches the dashboard.
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
try:
    from carbon import CSS  # type: ignore
except ImportError:
    CSS = "<style></style>"

st.set_page_config(page_title="Admin · Predictive Maintenance", layout="wide")
st.markdown(CSS, unsafe_allow_html=True)

INVESTIGATOR_API_URL  = os.getenv("INVESTIGATOR_API_URL", "").rstrip("/")
SIMULATOR_CONTROL_URL = os.getenv("SIMULATOR_CONTROL_URL", "").rstrip("/")
CONFLUENT_BOOTSTRAP   = os.getenv("CONFLUENT_BOOTSTRAP_SERVERS", "")
WO_INSTANCE      = os.getenv("WO_INSTANCE", "")


# ---------------------------------------------------------------------------
# Masthead
# ---------------------------------------------------------------------------
st.markdown(
    '<div class="cds-masthead">'
    '<span class="cds-wordmark">Predictive Maintenance — Admin</span>'
    '<span class="cds-status-pill" style="background:#0f62fe;">ADMIN</span>'
    '</div>',
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _http_get(url: str, timeout: float = 4.0) -> tuple[int, dict | str | None]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            try:
                return resp.status, json.loads(body)
            except json.JSONDecodeError:
                return resp.status, body[:200]
    except urllib.error.HTTPError as exc:
        return exc.code, None
    except Exception:
        return 0, None


def _http_post_json(url: str, payload: dict, timeout: float = 5.0) -> tuple[int, dict | str | None]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=data, method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            try:
                return resp.status, json.loads(body)
            except json.JSONDecodeError:
                return resp.status, body[:200]
    except urllib.error.HTTPError as exc:
        return exc.code, None
    except Exception:
        return 0, None


# ---------------------------------------------------------------------------
# Simulator control
# ---------------------------------------------------------------------------
st.markdown("<hr><h4>Simulator</h4>", unsafe_allow_html=True)

if not SIMULATOR_CONTROL_URL:
    st.warning(
        "`SIMULATOR_CONTROL_URL` is not set. Start the lab with `app-run-local.sh` "
        "and it will be set automatically, or set it manually in `lab/.env`."
    )
else:
    status_code, status_body = _http_get(f"{SIMULATOR_CONTROL_URL}/status")
    running = False
    sent = 0
    uptime = 0
    if isinstance(status_body, dict):
        running = bool(status_body.get("running"))
        sent = int(status_body.get("sent", 0))
        uptime = int(status_body.get("uptime_s", 0))

    col_a, col_b, col_c = st.columns([1, 1, 2])
    with col_a:
        st.metric("Stream", "RUNNING" if running else "STOPPED")
    with col_b:
        st.metric("Readings sent", f"{sent:,}")
    with col_c:
        st.metric("Uptime (s)", f"{uptime:,}")

    btn_cols = st.columns(2)
    with btn_cols[0]:
        if st.button("Start stream",
                     type="primary" if not running else "secondary",
                     use_container_width=True,
                     disabled=running):
            code, _ = _http_post_json(f"{SIMULATOR_CONTROL_URL}/control", {"action": "start"})
            if 200 <= code < 300:
                st.success("Stream started")
                st.rerun()
            else:
                st.error(f"Start failed (HTTP {code or 'no-response'})")
    with btn_cols[1]:
        if st.button("Stop stream",
                     type="primary" if running else "secondary",
                     use_container_width=True,
                     disabled=not running):
            code, _ = _http_post_json(f"{SIMULATOR_CONTROL_URL}/control", {"action": "stop"})
            if 200 <= code < 300:
                st.success("Stream stopped")
                st.rerun()
            else:
                st.error(f"Stop failed (HTTP {code or 'no-response'})")


# ---------------------------------------------------------------------------
# Health panel
# ---------------------------------------------------------------------------
st.markdown("<hr><h4>Health</h4>", unsafe_allow_html=True)

checks = []

# investigator-api
if INVESTIGATOR_API_URL:
    code, _ = _http_get(f"{INVESTIGATOR_API_URL}/healthz")
    checks.append(("investigator-api", 200 <= code < 300, INVESTIGATOR_API_URL))
else:
    checks.append(("investigator-api", False, "INVESTIGATOR_API_URL not set"))

# simulator
if SIMULATOR_CONTROL_URL:
    code, _ = _http_get(f"{SIMULATOR_CONTROL_URL}/healthz")
    checks.append(("simulator", 200 <= code < 300, SIMULATOR_CONTROL_URL))
else:
    checks.append(("simulator", False, "SIMULATOR_CONTROL_URL not set"))

# Confluent / Orchestrate are just env-var presence; a proper check would be
# a test produce / IAM token exchange, both of which cost real credits.
checks.append(("confluent config", bool(CONFLUENT_BOOTSTRAP), CONFLUENT_BOOTSTRAP or "not configured"))
checks.append(("orchestrate config", bool(WO_INSTANCE), WO_INSTANCE or "not configured"))

for name, ok, detail in checks:
    dot = ("🟢" if ok else "🔴")
    st.markdown(
        f'<div class="cds-card" style="padding:10px; margin-bottom:6px; '
        f'border-left:4px solid {"#6fdc8c" if ok else "#fa4d56"};">'
        f'<strong>{dot} {name}</strong>'
        f'<div class="cds-caption">{detail}</div>'
        f'</div>',
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Reset
# ---------------------------------------------------------------------------
st.markdown("<hr><h4>Reset</h4>", unsafe_allow_html=True)
st.caption("Clear injections, activity log, and chart state. Does NOT touch the DB.")
if st.button("Reset demo state", type="primary"):
    # Clear local tmp files
    for path in ("/tmp/anomaly_target.json", "/tmp/agent_activity.log"):
        try:
            os.remove(path)
        except FileNotFoundError:
            pass

    # Clear agent activity from the investigator-api DB when deployed
    investigator_url = os.getenv("INVESTIGATOR_API_URL", "").rstrip("/")
    if investigator_url:
        try:
            req = urllib.request.Request(
                f"{investigator_url}/agent_activity",
                method="DELETE",
            )
            with urllib.request.urlopen(req, timeout=5):
                pass
        except Exception as exc:
            st.warning(f"Could not clear remote agent activity: {exc}")

    # Wipe all session state then rebuild required defaults
    for k in list(st.session_state.keys()):
        st.session_state.pop(k, None)
    st.session_state.sensor_data = defaultdict(lambda: defaultdict(list))
    st.session_state.alerts = []
    st.session_state.readings_count = 0
    st.session_state.anomaly_count = 0
    st.session_state.selected_machine = None
    st.session_state.stream_stopped = True
    st.success("Reset done. Navigate to the dashboard to see the fresh state.")
