-- +goose Up
CREATE SCHEMA orders;
CREATE TABLE orders.orders (id UUID PRIMARY KEY);
CREATE TABLE orders.lines (
    tenant_id UUID NOT NULL,
    id        UUID PRIMARY KEY,
    order_id  UUID REFERENCES orders.orders (id)
);
ALTER TABLE orders.lines ENABLE ROW LEVEL SECURITY;
INSERT INTO orders.orders VALUES (gen_random_uuid());
