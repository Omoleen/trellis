-- +goose Up
SET lock_timeout = '2s';
ALTER TABLE billing.invoices ADD COLUMN currency TEXT NULL;
-- +goose Down
ALTER TABLE billing.invoices DROP COLUMN currency;
