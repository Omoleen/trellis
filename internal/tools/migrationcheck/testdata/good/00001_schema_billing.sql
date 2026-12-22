-- +goose Up
-- +goose StatementBegin
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'billing_rw') THEN CREATE ROLE billing_rw NOLOGIN; END IF;
END $$;
-- +goose StatementEnd
CREATE SCHEMA billing;
CREATE TABLE billing.customers (
    tenant_id UUID NOT NULL,
    id        UUID NOT NULL,
    PRIMARY KEY (tenant_id, id)
);
ALTER TABLE billing.customers ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing.customers FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON billing.customers USING (tenant_id = current_setting('app.tenant_id')::uuid);
CREATE TABLE billing.invoices (
    tenant_id   UUID NOT NULL,
    id          UUID NOT NULL,
    customer_id UUID NOT NULL,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, customer_id) REFERENCES billing.customers (tenant_id, id)
);
ALTER TABLE billing.invoices ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing.invoices FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON billing.invoices USING (tenant_id = current_setting('app.tenant_id')::uuid);
CREATE INDEX invoices_customer ON billing.invoices (tenant_id, customer_id);

-- +goose Down
DROP SCHEMA billing CASCADE;
