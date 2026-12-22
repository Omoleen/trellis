-- +goose Up
CREATE TABLE orders.orders (tenant_id UUID NOT NULL, id UUID NOT NULL, invoice_id UUID);
GRANT SELECT ON orders.orders TO billing_rw;
