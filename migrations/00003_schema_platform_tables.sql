-- Platform tables and the queue's grants (BASE §3.1, §5.3, §6.5, §7.3, §10.8).
-- +goose Up

-- The queue. The driver's own connections (fetching, River's maintenance)
-- run as app_rw without SET ROLE; domain transactions enqueue and complete
-- jobs as their domain role, through platform_client.
GRANT USAGE ON SCHEMA river TO app_rw, platform_client;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA river TO app_rw;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA river TO app_rw, platform_client;
GRANT SELECT, INSERT, UPDATE ON river.river_job TO platform_client;

-- The event log (J7): position orders events; txid lets the dispatcher wait
-- for slower transactions so it never skips one (§7.5).
CREATE TABLE platform.events (
    position   BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    txid       XID8        NOT NULL DEFAULT pg_current_xact_id(),
    event_id   UUID        NOT NULL UNIQUE,
    event_type TEXT        NOT NULL,
    tenant_id  UUID        NOT NULL,
    envelope   JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX events_type_order ON platform.events (event_type, txid, position);

-- One cursor per subscriber: how far its deliveries have been created.
CREATE TABLE platform.event_cursors (
    subscriber TEXT        PRIMARY KEY,
    event_type TEXT        NOT NULL,
    txid       XID8        NOT NULL,
    position   BIGINT      NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every tenant, for platform jobs that fan out per tenant (J9). The identity
-- domain inserts a row in the same transaction that creates a tenant.
CREATE TABLE platform.tenants (
    id         UUID        PRIMARY KEY,
    status     TEXT        NOT NULL DEFAULT 'active',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE platform.idempotency (
    scope         TEXT        NOT NULL,   -- "<tenant>:<actor>:<operation>"
    key           TEXT        NOT NULL,
    request_hash  BYTEA       NOT NULL,
    claim_token   UUID        NOT NULL,
    status        TEXT        NOT NULL CHECK (status IN ('in_progress', 'committed', 'completed')),
    locked_until  TIMESTAMPTZ NOT NULL,
    response_code INT         NULL,
    response_body BYTEA       NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);
CREATE INDEX idx_platform_idempotency_created ON platform.idempotency (created_at);

CREATE TABLE platform.backfills (
    name         TEXT        PRIMARY KEY,           -- migration file name without .go
    status       TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'done')),
    rows_done    BIGINT      NOT NULL DEFAULT 0,
    locked_by    TEXT        NULL,
    locked_until TIMESTAMPTZ NULL,
    last_error   TEXT        NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ NULL
);

CREATE TABLE platform.instances (
    id           TEXT        PRIMARY KEY,   -- INSTANCE_ID: the pod name (downward API) or hostname
    role         TEXT        NOT NULL,      -- api | worker
    version      TEXT        NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

GRANT INSERT ON platform.events, platform.tenants TO platform_client;
GRANT SELECT, INSERT, UPDATE ON platform.idempotency TO platform_client;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA platform TO platform_rw;

-- +goose Down
DROP TABLE platform.instances, platform.backfills, platform.idempotency,
    platform.tenants, platform.event_cursors, platform.events;
REVOKE ALL ON ALL TABLES IN SCHEMA river FROM app_rw, platform_client;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA river FROM app_rw, platform_client;
REVOKE USAGE ON SCHEMA river FROM app_rw, platform_client;
