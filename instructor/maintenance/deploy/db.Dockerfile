## Postgres 16 with the maintenance schema + seed baked in.
##   Build context:  usecases/maintenance/
##   Dockerfile:     instructor/deploy/db.Dockerfile
##
## Used by the instructor docker-compose stack to run Postgres as a standalone
## service alongside investigator-api (compose path). For the Code Engine deploy,
## Postgres is embedded inside the investigator-api container (api.Dockerfile).
##
## Init scripts from /docker-entrypoint-initdb.d/ run on first boot against a
## fresh data dir; every container restart is a fresh DB — desired for a demo.
FROM postgres:16

ENV POSTGRES_DB=maintenance \
    POSTGRES_USER=maintenance \
    POSTGRES_PASSWORD=maintenance

COPY instructor/mcp/dbs/setup/01_schema.sql /docker-entrypoint-initdb.d/01_schema.sql
COPY instructor/mcp/dbs/setup/02_seed.sql   /docker-entrypoint-initdb.d/02_seed.sql

EXPOSE 5432
