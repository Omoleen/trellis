-- The orders domain: its role, schema and tables.
-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'orders_rw') THEN
        CREATE ROLE orders_rw NOLOGIN;
    END IF;
END
$$;
-- +goose StatementEnd
GRANT orders_rw TO app_rw;
GRANT platform_client TO orders_rw;
CREATE SCHEMA orders;
GRANT USAGE ON SCHEMA orders TO orders_rw;

CREATE TABLE orders.orders (
    tenant_id   UUID        NOT NULL,
    id          UUID        NOT NULL,
    customer_id UUID        NOT NULL,
    status      TEXT        NOT NULL CHECK (status IN ('placed', 'invoiced')),
    total_cents BIGINT      NOT NULL CHECK (total_cents >= 0),
    invoice_id  UUID        NULL,
    version     BIGINT      NOT NULL DEFAULT 1,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id)
);
ALTER TABLE orders.orders ENABLE ROW LEVEL SECURITY;
ALTER TABLE orders.orders FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON orders.orders
    USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);

CREATE TABLE orders.order_lines (
    tenant_id  UUID   NOT NULL,
    order_id   UUID   NOT NULL,
    line       INT    NOT NULL,
    sku        TEXT   NOT NULL,
    quantity   INT    NOT NULL CHECK (quantity > 0),
    unit_cents BIGINT NOT NULL CHECK (unit_cents >= 0),
    PRIMARY KEY (tenant_id, order_id, line),
    FOREIGN KEY (tenant_id, order_id) REFERENCES orders.orders (tenant_id, id)
);
ALTER TABLE orders.order_lines ENABLE ROW LEVEL SECURITY;
ALTER TABLE orders.order_lines FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON orders.order_lines
    USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);

GRANT SELECT, INSERT, UPDATE ON orders.orders, orders.order_lines TO orders_rw;

-- +goose Down
DROP SCHEMA orders CASCADE;
