## MCP server — wraps investigator_api as stdio or SSE MCP tools.
##
##   Build context: . (repo root)
##   Dockerfile:    instructor/maintenance/mcp/Dockerfile
##
## Transport is selected at runtime via MCP_TRANSPORT (or --sse flag):
##   stdio (default)  — pipe-based, used by Claude Desktop and local clients.
##   sse              — HTTP SSE on MCP_PORT (default 8000), used by remote
##                      clients that can't exec a subprocess.
##
## Confluent endpoints are passed in as environment variables so clients can
## supply their own cluster without rebuilding the image.
FROM python:3.12-slim

WORKDIR /app

COPY instructor/maintenance/mcp/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY instructor/maintenance/mcp/server.py .
COPY instructor/maintenance/mcp/tools/ tools/
COPY instructor/maintenance/mcp/dbs/ dbs/

# ── Investigator API ────────────────────────────────────────────────────────
ENV INVESTIGATOR_API_URL=http://investigator-api:8080

# ── Confluent endpoints (override at `docker run -e` or via .env) ───────────
ENV CONFLUENT_BOOTSTRAP_SERVERS="" \
    CONFLUENT_API_KEY="" \
    CONFLUENT_API_SECRET="" \
    CONFLUENT_SCHEMA_REGISTRY_URL="" \
    CONFLUENT_SR_API_KEY="" \
    CONFLUENT_SR_API_SECRET=""

# ── SSE transport settings ───────────────────────────────────────────────────
# Set MCP_TRANSPORT=sse to switch from stdio to HTTP SSE.
ENV MCP_TRANSPORT=stdio \
    MCP_HOST=0.0.0.0 \
    MCP_PORT=8000 \
    PYTHONUNBUFFERED=1

EXPOSE 8000

CMD ["python", "server.py"]
