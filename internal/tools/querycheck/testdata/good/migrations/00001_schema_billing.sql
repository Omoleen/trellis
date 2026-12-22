-- +goose Up
CREATE TABLE billing.invoices (tenant_id UUID NOT NULL, id UUID NOT NULL, plan_id UUID);
CREATE TABLE billing.invoice_lines (tenant_id UUID NOT NULL, invoice_id UUID NOT NULL, cents BIGINT);
CREATE TABLE billing.plans (tenant_id UUID NOT NULL, id UUID NOT NULL, name TEXT);
-- +goose Down
DROP TABLE billing.plans;
