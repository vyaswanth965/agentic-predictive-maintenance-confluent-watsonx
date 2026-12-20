#!/usr/bin/env bash
# Entrypoint for the `app` CE container. Starts Caddy in the background,
# then execs Streamlit on $STREAMLIT_PORT. The chat sidecar is started
# inside the Streamlit process (via @st.cache_resource in app.py) on
# $CHAT_SERVER_PORT, which Caddy proxies under /chat.html.
set -euo pipefail

: "${STREAMLIT_PORT:=8501}"

# Caddy in the foreground would block Streamlit; background it.
caddy run --config /etc/caddy/Caddyfile --adapter caddyfile &

exec streamlit run app/frontend/app.py \
    --server.address=0.0.0.0 \
    --server.port="${STREAMLIT_PORT}" \
    --server.headless=true \
    --browser.gatherUsageStats=false
