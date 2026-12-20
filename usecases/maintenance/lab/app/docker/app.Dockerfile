## Streamlit app + chat sidecar + Caddy reverse proxy.
##
## CE exposes ONE external port per app. We multiplex:
##   8080 (external)  →  Caddy
##                         ├── /chat.html   → 127.0.0.1:8060  (chat sidecar)
##                         └── /*           → 127.0.0.1:8501  (Streamlit, incl WebSocket)
##
##   Build context:  usecases/maintenance/
##   Dockerfile:     lab/app/docker/app.Dockerfile
FROM python:3.12-slim

WORKDIR /app

# Base Python deps plus curl / tar / ca-certificates for the Caddy binary fetch.
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc build-essential curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Caddy v2 — static Go binary, no apt / gpg / repos required. Makes the build
# bulletproof on Code Engine's build nodes.
ARG CADDY_VERSION=2.8.4
RUN ARCH="$(uname -m)" \
    && case "$ARCH" in \
        x86_64)  CADDY_ARCH=amd64 ;; \
        aarch64) CADDY_ARCH=arm64 ;; \
        *) echo "unsupported arch: $ARCH" && exit 1 ;; \
    esac \
    && curl -fsSL -o /tmp/caddy.tar.gz \
        "https://github.com/caddyserver/caddy/releases/download/v${CADDY_VERSION}/caddy_${CADDY_VERSION}_linux_${CADDY_ARCH}.tar.gz" \
    && tar -xzf /tmp/caddy.tar.gz -C /usr/local/bin caddy \
    && chmod +x /usr/local/bin/caddy \
    && rm /tmp/caddy.tar.gz \
    && /usr/local/bin/caddy version

COPY lab/app/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r /app/requirements.txt

COPY lab/app/frontend/  /app/app/frontend/
COPY lab/app/simulator/ /app/simulator/
COPY lab/app/frontend/.streamlit/ /app/.streamlit/
RUN mkdir -p /etc/caddy
COPY lab/app/docker/Caddyfile        /etc/caddy/Caddyfile
COPY lab/app/docker/app-entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

ENV PYTHONUNBUFFERED=1 \
    PORT=8080 \
    STREAMLIT_PORT=8501 \
    CHAT_SERVER_BIND=127.0.0.1 \
    CHAT_SERVER_HOST=127.0.0.1 \
    CHAT_SERVER_PORT=8060 \
    CHAT_URL=/chat.html

EXPOSE 8080

CMD ["/app/entrypoint.sh"]
