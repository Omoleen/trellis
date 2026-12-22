-- +goose Up
CREATE TABLE billing.invoices (tenant_id UUID NOT NULL, id UUID NOT NULL);
CREATE TABLE billing.plans (tenant_id UUID NOT NULL, id UUID NOT NULL);
CREATE TABLE billing.orphans (tenant_id UUID NOT NULL);
CREATE TABLE billing.shared (tenant_id UUID NOT NULL);
CREATE TABLE orders.orders (tenant_id UUID NOT NULL, id UUID NOT NULL);
CREATE TABLE orders.secrets (tenant_id UUID NOT NULL, id UUID NOT NULL);
GRANT SELECT ON orders.orders TO billing_rw;
