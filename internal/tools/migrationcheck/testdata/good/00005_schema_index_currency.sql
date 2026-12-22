-- +goose NO TRANSACTION
-- +goose Up
SET lock_timeout = '5s';
CREATE INDEX CONCURRENTLY invoices_currency ON billing.invoices (tenant_id, currency);
-- +goose Down
DROP INDEX CONCURRENTLY billing.invoices_currency;
