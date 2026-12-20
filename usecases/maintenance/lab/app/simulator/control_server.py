"""Tiny HTTP control plane for the sensor simulator.

Runs as a daemon thread alongside the producer. Exposes:

    GET  /status           -> {"running": bool, "uptime_s": int, "sent": int}
    POST /control          -> body {"action": "start"|"stop"} or ?action=start
    GET  /healthz          -> {"status": "ok"}

The producer thread reads the shared `state` dict and only emits messages
when state["running"] is True. Default state: stopped. Admin panel in the
Streamlit app flips this flag via HTTP.
"""

from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


def make_state() -> dict:
    return {
        "running":  False,
        "started":  time.time(),
        "sent":     0,
        "errors":   0,
    }


def _make_handler(state: dict):
    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            return  # quiet

        def _json(self, code: int, body: dict) -> None:
            data = json.dumps(body).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(data)

        def do_OPTIONS(self):  # CORS preflight
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.end_headers()

        def _handle_control(self, action: str):
            if action == "start":
                state["running"] = True
                return self._json(200, {"status": "ok", "running": True})
            if action == "stop":
                state["running"] = False
                return self._json(200, {"status": "ok", "running": False})
            return self._json(400, {"status": "error", "error": f"unknown action {action!r}"})

        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path == "/healthz":
                return self._json(200, {"status": "ok"})
            if parsed.path == "/status":
                return self._json(200, {
                    "running":  state["running"],
                    "uptime_s": int(time.time() - state["started"]),
                    "sent":     state["sent"],
                    "errors":   state["errors"],
                })
            if parsed.path == "/control":
                # Convenience: also accept ?action=start|stop via GET.
                q = parse_qs(parsed.query)
                action = (q.get("action") or [""])[0].lower()
                return self._handle_control(action)
            return self._json(404, {"status": "error", "error": f"no route {parsed.path}"})

        def do_POST(self):
            parsed = urlparse(self.path)
            if parsed.path != "/control":
                return self._json(404, {"status": "error", "error": f"no route {parsed.path}"})
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length else b""
            try:
                payload = json.loads(body) if body else {}
            except json.JSONDecodeError:
                return self._json(400, {"status": "error", "error": "invalid json"})
            action = (payload.get("action") or "").lower()
            return self._handle_control(action)

    return _Handler


def start(state: dict, host: str, port: int) -> tuple[ThreadingHTTPServer, threading.Thread]:
    """Start the control server in a daemon thread. Returns (server, thread)."""
    server = ThreadingHTTPServer((host, port), _make_handler(state))
    thread = threading.Thread(
        target=server.serve_forever,
        name=f"simulator-control-{port}",
        daemon=True,
    )
    thread.start()
    return server, thread


def run() -> None:
    """Module entry point. Starts the control server + the producer in a
    worker thread, with the producer gated on state["running"]."""
    from . import sensor_producer

    state = make_state()

    host = os.environ.get("SIMULATOR_CONTROL_BIND", "0.0.0.0")
    port = int(os.environ.get("SIMULATOR_CONTROL_PORT", "8080"))

    # Allow starting "hot" so `SIMULATOR_AUTOSTART=1 …` just works.
    if os.environ.get("SIMULATOR_AUTOSTART", "").lower() in ("1", "true", "yes"):
        state["running"] = True

    start(state, host=host, port=port)
    print(f"simulator control listening on http://{host}:{port}  "
          f"(autostart={'yes' if state['running'] else 'no'})")

    # Producer worker — re-enters sensor_producer but respects the flag.
    producer_thread = threading.Thread(
        target=sensor_producer.run_with_state,
        args=(state,),
        name="simulator-producer",
        daemon=True,
    )
    producer_thread.start()

    # Keep the main thread alive.
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    run()
