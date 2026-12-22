-- Test fixture mirroring core/03-data.md §3.1-3.2: NOINHERIT login role,
-- one role per domain, forced RLS. Roles are server-wide, so every CREATE ROLE
-- is guarded (the fixture may run against a shared test server).
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_rw') THEN
        CREATE ROLE app_rw LOGIN NOINHERIT;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'platform_client') THEN
        CREATE ROLE platform_client NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'billing_rw') THEN
        CREATE ROLE billing_rw NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'orders_rw') THEN
        CREATE ROLE orders_rw NOLOGIN;
    END IF;
END $$;
GRANT billing_rw, orders_rw TO app_rw;
GRANT platform_client TO billing_rw, orders_rw;

CREATE SCHEMA billing;
CREATE SCHEMA orders;
GRANT USAGE ON SCHEMA billing TO billing_rw;
GRANT USAGE ON SCHEMA orders TO orders_rw;

CREATE TABLE billing.invoices (
    id        UUID   PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID   NOT NULL,
    note      TEXT   NOT NULL DEFAULT '',
    version   BIGINT NOT NULL DEFAULT 1
);
ALTER TABLE billing.invoices ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing.invoices FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON billing.invoices
    USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
GRANT SELECT, INSERT, UPDATE, DELETE ON billing.invoices TO billing_rw;

CREATE TABLE orders.orders (
    id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL,
    note      TEXT NOT NULL DEFAULT ''
);
ALTER TABLE orders.orders ENABLE ROW LEVEL SECURITY;
ALTER TABLE orders.orders FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON orders.orders
    USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
GRANT SELECT, INSERT, UPDATE, DELETE ON orders.orders TO orders_rw;

-- A deferred constraint is checked at COMMIT, so a duplicate makes the
-- commit itself fail (tests of commit failures).
CREATE TABLE billing.numbers (
    tenant_id UUID NOT NULL,
    n         INT  NOT NULL,
    CONSTRAINT numbers_unique UNIQUE (tenant_id, n) DEFERRABLE INITIALLY DEFERRED
);
ALTER TABLE billing.numbers ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing.numbers FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON billing.numbers
    USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
GRANT SELECT, INSERT ON billing.numbers TO billing_rw;
