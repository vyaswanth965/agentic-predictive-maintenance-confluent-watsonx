-- Schema for the maintenance database used by db_investigator_agent.
-- Applied on first boot via /docker-entrypoint-initdb.d.

CREATE TABLE machines (
    machine_id       TEXT PRIMARY KEY,
    machine_type     TEXT NOT NULL,
    facility         TEXT NOT NULL,
    criticality      TEXT NOT NULL,
    technician_email TEXT  -- simple per-machine technician contact for alerts
);

CREATE TABLE maintenance_history (
    id           SERIAL PRIMARY KEY,
    machine_id   TEXT NOT NULL REFERENCES machines(machine_id),
    event_date   DATE NOT NULL,
    event_type   TEXT NOT NULL,
    description  TEXT NOT NULL,
    technician   TEXT NOT NULL
);
CREATE INDEX ON maintenance_history (machine_id, event_date DESC);

CREATE TABLE parts_inventory (
    part_number     TEXT PRIMARY KEY,
    description     TEXT NOT NULL,
    machine_type    TEXT NOT NULL,
    quantity        INT  NOT NULL,
    status          TEXT NOT NULL,
    lead_time_days  INT  NOT NULL
);
CREATE INDEX ON parts_inventory (machine_type);

CREATE TABLE incidents (
    id           SERIAL PRIMARY KEY,
    machine_id   TEXT NOT NULL REFERENCES machines(machine_id),
    started_at   TIMESTAMPTZ NOT NULL,
    resolved_at  TIMESTAMPTZ,
    severity     TEXT NOT NULL,
    description  TEXT NOT NULL,
    root_cause   TEXT
);
CREATE INDEX ON incidents (machine_id, started_at DESC);
CREATE INDEX ON incidents (started_at DESC) WHERE resolved_at IS NULL;

-- Shared activity log for the bridge consumer (alert_consumer.py) and the
-- DEMO=4 dashboard. Cross-container in CE, so /tmp/agent_activity.log doesn't
-- work; investigator-api proxies writes/reads over HTTP to this table.
CREATE TABLE agent_activity (
    id      SERIAL PRIMARY KEY,
    ts      TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload JSONB       NOT NULL
);
CREATE INDEX ON agent_activity (ts DESC);

-- Read-only role used by db_investigator_agent tools.
CREATE ROLE investigator_ro LOGIN PASSWORD 'investigator_ro';
GRANT CONNECT ON DATABASE maintenance TO investigator_ro;
GRANT USAGE ON SCHEMA public TO investigator_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO investigator_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO investigator_ro;

-- agent_activity needs INSERT (bridge POST) and DELETE (demo reset button).
-- /query still blocks writes via the keyword filter.
GRANT INSERT, DELETE ON agent_activity TO investigator_ro;
GRANT USAGE, SELECT ON SEQUENCE agent_activity_id_seq TO investigator_ro;
