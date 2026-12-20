#!/usr/bin/env bash
# investigator-api entrypoint: start Postgres in the background (using the
# base image's native init + seed flow), wait for it, then exec uvicorn.
set -uo pipefail

echo "[entrypoint] whoami=$(id -a)"
echo "[entrypoint] PGDATA=$PGDATA"
echo "[entrypoint] starting Postgres via docker-entrypoint.sh…"

# Start Postgres in the background. Tag every line so we can distinguish
# Postgres output from uvicorn output in mixed CE logs.
( /usr/local/bin/docker-entrypoint.sh postgres 2>&1 | sed -u 's/^/[pg] /' ) &
PG_PID=$!
echo "[entrypoint] docker-entrypoint.sh PID=$PG_PID"

# Wait up to 120s for Postgres to accept TCP connections.
for i in $(seq 1 120); do
    if pg_isready -U maintenance -h 127.0.0.1 -q; then
        echo "[entrypoint] pg_isready succeeded after ${i}s"
        break
    fi
    if ! kill -0 "$PG_PID" 2>/dev/null; then
        echo "[entrypoint] FATAL: docker-entrypoint.sh exited before Postgres was ready (after ${i}s)"
        wait "$PG_PID" 2>/dev/null
        exit 1
    fi
    sleep 1
done
if ! pg_isready -U maintenance -h 127.0.0.1 -q; then
    echo "[entrypoint] FATAL: Postgres never became ready in 120s"
    exit 1
fi
echo "[entrypoint] Postgres ready — launching uvicorn."

uvicorn investigator_api.main:app --host 0.0.0.0 --port "${PORT:-8080}" 2>&1 | sed -u 's/^/[uv] /' &
UV_PID=$!
echo "[entrypoint] uvicorn PID=$UV_PID"

wait -n "$PG_PID" "$UV_PID"
STATUS=$?
echo "[entrypoint] a child process exited with status $STATUS — terminating container."
exit "$STATUS"
