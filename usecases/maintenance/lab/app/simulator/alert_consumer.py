"""Bridge consumer — reads equipment-alerts from Kafka, looks up the assigned
technician via investigator-api /technician_for (simple per-machine email),
and invokes the maintenance agent via the watsonx Orchestrate REST API so its email
tool can address the technician.

Appends each run as a JSON line to /tmp/agent_activity.log so the dashboard
can tail it for its agent-activity panel.
"""

import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

load_dotenv()

from .config import kafka_error_cb  # shared auth-error handler + log suppression

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("CONFLUENT_BOOTSTRAP_SERVERS", ""),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms":   "PLAIN",
    "sasl.username":     os.getenv("CONFLUENT_API_KEY", ""),
    "sasl.password":     os.getenv("CONFLUENT_API_SECRET", ""),
    "group.id":          "orchestrate-bridge",
    "auto.offset.reset":      "latest",
    "max.poll.interval.ms":   600000,
    "log_level":              0,
    "error_cb":               kafka_error_cb,
}

ALERTS_TOPIC         = "equipment-alerts"
ACTIVITY_LOG         = os.getenv("AGENT_ACTIVITY_LOG", "/tmp/agent_activity.log")
INSTANCE_URL         = os.getenv("WO_INSTANCE", "").rstrip("/")
API_KEY              = os.getenv("WO_API_KEY", "").strip()
INVESTIGATOR_API_URL = os.getenv("INVESTIGATOR_API_URL", "").rstrip("/")


def _maintenance_agent_id() -> str:
    """Re-read WO_MAINTENANCE_AGENT_ID from .env on every call.

    load_dotenv() runs once at import time. If WO_MAINTENANCE_AGENT_ID was empty
    at startup (student hadn't set it yet), os.environ retains that empty
    string. Calling load_dotenv(override=True) re-reads the file each time
    so the value is picked up as soon as the student adds it to .env —
    no restart required.
    """
    load_dotenv(override=True)
    return os.getenv("WO_MAINTENANCE_AGENT_ID", "").strip()

IAM_TOKEN_URL = "https://iam.cloud.ibm.com/identity/token"
_TOKEN = {"token": None, "expires_at": 0.0}


def append_activity(entry: dict) -> None:
    """Append an activity entry. POSTs to investigator-api when
    INVESTIGATOR_API_URL is set (CE deploy); falls back to /tmp for local runs."""
    entry["ts"] = datetime.now().isoformat(timespec="seconds")
    if INVESTIGATOR_API_URL:
        try:
            req = urllib.request.Request(
                f"{INVESTIGATOR_API_URL}/agent_activity",
                data=json.dumps(entry).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3) as resp:
                if 200 <= resp.status < 300:
                    return
        except Exception as exc:
            print(f"[warn] agent_activity POST failed, falling back to /tmp: {exc}")
    try:
        with open(ACTIVITY_LOG, "a") as f:
            f.write(json.dumps(entry) + "\n")
    except OSError:
        pass


def bearer() -> str:
    now = time.time()
    if _TOKEN["token"] and _TOKEN["expires_at"] - 60 > now:
        return _TOKEN["token"]
    data = urllib.parse.urlencode({
        "grant_type": "urn:ibm:params:oauth:grant-type:apikey",
        "apikey":     os.getenv("WO_API_KEY", "").strip(),
    }).encode()
    req = urllib.request.Request(
        IAM_TOKEN_URL, data=data,
        headers={"Content-Type": "application/x-www-form-urlencoded"}, method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        body = json.loads(resp.read().decode())
    _TOKEN["token"] = body["access_token"]
    _TOKEN["expires_at"] = now + body.get("expires_in", 3600)
    return _TOKEN["token"]


def lookup_technician(machine_id: str) -> str | None:
    """Look up technician_email from the machines table via /technician_for."""
    if not INVESTIGATOR_API_URL:
        return None
    url = f"{INVESTIGATOR_API_URL}/technician_for?{urllib.parse.urlencode({'machine_id': machine_id})}"
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            body = json.loads(resp.read().decode())
        return body.get("technician_email")
    except Exception as exc:
        print(f"technician lookup failed for {machine_id}: {exc}")
        return None


def invoke_agent(alert: dict) -> str:
    url = f"{os.getenv('WO_INSTANCE', '').rstrip('/')}/v1/orchestrate/{_maintenance_agent_id()}/chat/completions"
    try:
        token = bearer()
    except Exception as exc:
        return f"ERROR: IAM auth failed: {exc}"
    payload = json.dumps({
        "messages":    [{"role": "user", "content": json.dumps(alert)}],
        "stream":      False,
        "temperature": 0.2,
        "max_tokens":  1500,
    }).encode()
    req = urllib.request.Request(url, data=payload, method="POST",
                                 headers={"Authorization": f"Bearer {token}",
                                          "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            body = json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return f"ERROR: HTTP {exc.code}: {exc.read().decode(errors='replace')[:500]}"
    except Exception as exc:
        return f"ERROR: {exc}"
    choices = body.get("choices") or []
    if choices:
        content = (choices[0].get("message") or {}).get("content") or ""
        if content.strip():
            return content
    return json.dumps(body)[:2000]


def _start_healthz_server(port: int) -> None:
    """Tiny health-check listener so Code Engine accepts this workload as
    healthy. Only started when BRIDGE_HEALTHZ_PORT is set — local runs stay
    portless."""
    class _H(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args): return
        def do_GET(self):
            if self.path in ("/", "/healthz"):
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"status":"ok"}')
            else:
                self.send_response(404); self.end_headers()

    server = ThreadingHTTPServer(("0.0.0.0", port), _H)
    threading.Thread(target=server.serve_forever, name=f"bridge-healthz-{port}",
                     daemon=True).start()
    print(f"bridge healthz listening on http://0.0.0.0:{port}/healthz")


def run() -> None:
    healthz_port = os.getenv("BRIDGE_HEALTHZ_PORT", "").strip()
    if healthz_port:
        try:
            _start_healthz_server(int(healthz_port))
        except (OSError, ValueError) as exc:
            print(f"WARN: healthz server failed to start on {healthz_port}: {exc}")

    missing = [k for k, v in (("WO_INSTANCE", INSTANCE_URL),
                              ("WO_API_KEY", API_KEY)) if not v]
    if missing:
        print(f"[warn] maintenance dispatch not configured ({', '.join(missing)} not set) — "
              f"alerts will be logged but Orchestrate dispatch is disabled")

    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe([ALERTS_TOPIC])
    print(f"bridge consumer on '{ALERTS_TOPIC}', maintenance agent={'ready' if (INSTANCE_URL and API_KEY and _maintenance_agent_id()) else 'disabled'}")

    # One alert per (machine, sensor) per injection. 90s cooldown outlasts the
    # auto-clear window in sensor_producer so burst windows from the same
    # injection are suppressed.
    DEDUP_COOLDOWN_S = 90
    _last_alert: dict[tuple, float] = {}

    # Track WO_INSTANCE / WO_API_KEY so we can print a status line the moment
    # the user pastes them into .env — no restart required.
    _wo_prev = (bool(INSTANCE_URL), bool(API_KEY))

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                # Re-read .env on every idle tick so credentials added after
                # startup are picked up automatically.
                load_dotenv(override=True)
                _wo_cur = (bool(os.getenv("WO_INSTANCE", "").strip()),
                           bool(os.getenv("WO_API_KEY", "").strip()))
                if _wo_cur != _wo_prev:
                    _wo_prev = _wo_cur
                    if all(_wo_cur):
                        print("[info] Orchestrate credentials detected — maintenance dispatch enabled")
                    else:
                        missing = [k for k, v in (("WO_INSTANCE", _wo_cur[0]),
                                                   ("WO_API_KEY", _wo_cur[1])) if not v]
                        print(f"[warn] Orchestrate credentials removed ({', '.join(missing)} unset)")
                continue
            if msg.error():
                if msg.error().code() not in (KafkaError._PARTITION_EOF, KafkaError.UNKNOWN_TOPIC_OR_PART):
                    print(f"kafka error: {msg.error()}")
                continue
            try:
                raw = msg.value()
                if raw[:1] == b"\x00":
                    raw = raw[5:]
                alert = json.loads(raw.decode())
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                print(f"parse error: {exc}"); continue

            dedup_key = (alert.get("machine_id"), alert.get("sensor_type"))
            now = time.time()
            if now - _last_alert.get(dedup_key, 0.0) < DEDUP_COOLDOWN_S:
                continue
            _last_alert[dedup_key] = now

            # Look up technician email from machines table
            email = lookup_technician(alert.get("machine_id", ""))
            if email:
                alert["technician_email"] = email
            else:
                print(f"[warn] no technician_email for {alert.get('machine_id')}; skipping email path")
                alert["technician_email"] = None

            print(f"[{time.strftime('%H:%M:%S')}] alert {alert.get('machine_id')} "
                  f"{alert.get('sensor_type')} → {email or '(no email)'}")
            append_activity({"type": "alert", "alert": alert})

            agent_id = _maintenance_agent_id()
            if os.getenv("WO_INSTANCE", "").strip() and os.getenv("WO_API_KEY", "").strip() and agent_id:
                response = invoke_agent(alert)
                print(response); print("-" * 60)
                append_activity({"type": "response",
                                 "machine_id": alert.get("machine_id"), "text": response})
    except KeyboardInterrupt:
        print("\nshutting down")
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
