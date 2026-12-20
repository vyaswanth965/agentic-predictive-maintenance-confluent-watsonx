## investigator-api: FastAPI + embedded Postgres 16 in one container.
##
## Code Engine only routes HTTP/gRPC between apps — TCP on port 5432 can't
## cross the project-internal gateway. So we co-locate Postgres and FastAPI
## and have them talk over 127.0.0.1:5432.
##
##   Build context:  . (repo root)
##   Dockerfile:     instructor/maintenance/deploy/api.Dockerfile
FROM postgres:16

# --- Python 3 + psycopg + fastapi + uvicorn -------------------------------
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 python3-pip python3-venv \
        ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY instructor/maintenance/investigator/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --break-system-packages -r /app/requirements.txt

COPY instructor/maintenance/investigator/ /app/investigator_api/

# --- Postgres init scripts (schema + seed on first boot) ------------------
COPY instructor/maintenance/mcp/dbs/setup/01_schema.sql /docker-entrypoint-initdb.d/01_schema.sql
COPY instructor/maintenance/mcp/dbs/setup/02_seed.sql   /docker-entrypoint-initdb.d/02_seed.sql

# --- Entrypoint orchestrates Postgres startup + uvicorn -------------------
COPY instructor/maintenance/deploy/api-entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

ENV POSTGRES_DB=maintenance \
    POSTGRES_USER=maintenance \
    POSTGRES_PASSWORD=maintenance \
    PGDATA=/var/lib/postgresql/data/pgdata \
    INVESTIGATOR_DATABASE_URL=postgresql://investigator_ro:investigator_ro@127.0.0.1:5432/maintenance \
    PYTHONUNBUFFERED=1 \
    PORT=8080

EXPOSE 8080

# Run as the `postgres` user — the base image expects this for initdb.
USER postgres

CMD ["/app/entrypoint.sh"]
