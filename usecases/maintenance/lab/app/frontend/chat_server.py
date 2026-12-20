"""Tiny HTTP server that serves the watsonx Orchestrate chat-embed HTML.

Why this exists: Streamlit's `components.v1.html` wraps HTML in a `srcdoc`
iframe, which gives it a `null` origin. The IBM wxoLoader SDK silently refuses
to mount inside a null-origin frame. We work around it by serving the same
HTML from a tiny HTTP server, then pointing `components.v1.iframe` at it —
that gives the iframe a real origin (`http://localhost:<port>`) that
Orchestrate will accept.

Started once per Streamlit process via `start_chat_server()` (cached via
`@st.cache_resource` in app.py). Binds to 127.0.0.1 so it's never exposed
off-host.
"""

from __future__ import annotations

import html as _html
import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

logger = logging.getLogger(__name__)

_HTML_TEMPLATE = """<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>Investigator chat</title>
  <style>
    /* Transparent body so only widget-painted elements show. */
    html, body {
      margin: 0;
      padding: 0;
      height: 100%;
      background: transparent;
      color: #161616;
      font-family: 'IBM Plex Sans', Helvetica, Arial, sans-serif;
      color-scheme: light;
    }
    #root { width: 100%; height: 100%; }

    /* IBM widget's outer containers paint full-size backgrounds (Gray 10
     * theme wrapper + a white container). Override them so only the
     * launcher button (and later, the chat panel itself) is visible. */
    .WxOChatApp__root,
    .WxOChatContainer,
    .WxOChatContainer.WxOChatReset.WxOChatStyles,
    .WxOChatApp__themeWrapper,
    .WxOChatApp__themeWrapper.cds--g10,
    .WxOChatApp__themeWrapper.cds--layer-one,
    .wxo-float-container,
    .wxo-float-container.WxOChat--hasGradient {
      background: transparent !important;
      background-color: transparent !important;
      background-image: none !important;
    }
  </style>
</head>
<body>
  <div id="root"></div>
  <script>
    window.wxOConfiguration = __CONFIG__;

    // IBM widget paints opaque backgrounds on its outer theme wrappers
    // (.WxOChatContainer + .WxOChatApp__themeWrapper with cds--g10). Our
    // <style> CSS can't reach them because IBM's stylesheet loads later.
    // Use a MutationObserver to apply inline styles (highest specificity
    // with !important) as soon as those elements appear, and re-apply
    // whenever the widget re-renders.
    //
    // CHAT_OPEN_SELECTORS: when the chat panel is open, we WANT the inner
    // panel to keep its background (otherwise text is unreadable). Only
    // hit the outer theme wrappers, not the panel itself.
    const OUTER_BG_SELECTORS = [
      '.WxOChatContainer',
      '.WxOChatApp__root',
      '.WxOChatApp__themeWrapper',
      '.wxo-float-container',
    ];
    function stripOuterBackgrounds() {
      OUTER_BG_SELECTORS.forEach(function (sel) {
        document.querySelectorAll(sel).forEach(function (el) {
          el.style.setProperty('background', 'transparent', 'important');
          el.style.setProperty('background-color', 'transparent', 'important');
          el.style.setProperty('background-image', 'none', 'important');
        });
      });
    }
    const observer = new MutationObserver(stripOuterBackgrounds);

    setTimeout(function () {
      const script = document.createElement('script');
      script.src = window.wxOConfiguration.hostURL + '/wxochat/wxoLoader.js?embed=true';
      script.addEventListener('load', function () {
        wxoLoader.init();
        // Constantly overwrite IBM's outer backgrounds. MutationObserver
        // loses races with React re-renders inside the widget, so a fast
        // interval is the only robust way to keep the wrappers transparent.
        // Inline setProperty('!important') beats IBM's stylesheet rules.
        setInterval(stripOuterBackgrounds, 100);
        stripOuterBackgrounds();
      });
      document.head.appendChild(script);
    }, 0);
  </script>
</body>
</html>
"""


def build_html(
    orchestration_id: str,
    host_url: str,
    deployment_platform: str,
    crn: str,
    agent_id: str,
) -> str:
    """Render the embed page with the given config baked in as JSON."""
    config = {
        "orchestrationID":    orchestration_id,
        "hostURL":            host_url,
        "rootElementID":      "root",
        "deploymentPlatform": deployment_platform,
        "crn":                crn,
        "chatOptions":        {"agentId": agent_id},
    }
    return _HTML_TEMPLATE.replace("__CONFIG__", json.dumps(config))


def _make_handler(rendered_html: str):
    class _Handler(BaseHTTPRequestHandler):
        # Silence the default stderr spam on every request.
        def log_message(self, fmt, *args):  # noqa: N802 (stdlib signature)
            logger.debug("chat_server %s - %s", self.address_string(), fmt % args)

        def do_GET(self):  # noqa: N802
            # Accept any path that starts with /chat.html (so ?v=... query
            # strings used for cache-busting still land here).
            if self.path == "/" or self.path.startswith("/chat.html") or self.path.startswith("/index.html"):
                body = rendered_html.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                # No caching — we iterate on the embed HTML during dev and
                # stale iframe HTML has cost us hours. Disable caching both
                # on this response and via the versioned query param in app.py.
                self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
                self.send_header("Pragma", "no-cache")
                self.send_header("Expires", "0")
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()
            msg = _html.escape(f"Not found: {self.path}")
            self.wfile.write(msg.encode("utf-8"))
    return _Handler


def start(
    *,
    host: str,
    port: int,
    orchestration_id: str,
    host_url: str,
    deployment_platform: str,
    crn: str,
    agent_id: str,
) -> tuple[ThreadingHTTPServer, threading.Thread]:
    """Start the HTTP server on a daemon thread. Returns (server, thread)."""
    rendered = build_html(
        orchestration_id=orchestration_id,
        host_url=host_url,
        deployment_platform=deployment_platform,
        crn=crn,
        agent_id=agent_id,
    )
    server = ThreadingHTTPServer((host, port), _make_handler(rendered))
    thread = threading.Thread(
        target=server.serve_forever,
        name=f"chat-server-{port}",
        daemon=True,
    )
    thread.start()
    logger.info("chat_server listening on http://%s:%d/chat.html", host, port)
    return server, thread
