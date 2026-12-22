-- The billing domain: its role, schema and tables (BASE §3.1, D4, D10).
-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'billing_rw') THEN
        CREATE ROLE billing_rw NOLOGIN;
    END IF;
END
$$;
-- +goose StatementEnd
GRANT billing_rw TO app_rw;
GRANT platform_client TO billing_rw;
CREATE SCHEMA billing;
GRANT USAGE ON SCHEMA billing TO billing_rw;

CREATE TABLE billing.invoices (
    tenant_id   UUID        NOT NULL,
    id          UUID        NOT NULL,
    order_id    UUID        NOT NULL,
    status      TEXT        NOT NULL CHECK (status IN ('open', 'void')),
    total_cents BIGINT      NOT NULL CHECK (total_cents >= 0),
    version     BIGINT      NOT NULL DEFAULT 1,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, order_id)
);
ALTER TABLE billing.invoices ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing.invoices FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON billing.invoices
    USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
CREATE INDEX invoices_recent ON billing.invoices (tenant_id, created_at DESC, id DESC);

CREATE TABLE billing.invoice_lines (
    tenant_id   UUID   NOT NULL,
    invoice_id  UUID   NOT NULL,
    line        INT    NOT NULL,
    sku         TEXT   NOT NULL,
    quantity    INT    NOT NULL CHECK (quantity > 0),
    unit_cents  BIGINT NOT NULL CHECK (unit_cents >= 0),
    PRIMARY KEY (tenant_id, invoice_id, line),
    FOREIGN KEY (tenant_id, invoice_id) REFERENCES billing.invoices (tenant_id, id)
);
ALTER TABLE billing.invoice_lines ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing.invoice_lines FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON billing.invoice_lines
    USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);

GRANT SELECT, INSERT, UPDATE ON billing.invoices, billing.invoice_lines TO billing_rw;

-- +goose Down
DROP SCHEMA billing CASCADE;
