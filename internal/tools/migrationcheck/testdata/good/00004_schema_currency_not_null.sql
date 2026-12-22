-- +require-backfill 00002_data_fill_currency
-- +goose Up
SET lock_timeout = 5000;
ALTER TABLE billing.invoices ALTER COLUMN currency SET NOT NULL;
-- +goose Down
ALTER TABLE billing.invoices ALTER COLUMN currency DROP NOT NULL;
