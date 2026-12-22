-- +require-backfill 00007_data_backfill_invoice_currency
-- Contract (M7): every row has a currency now.
-- +goose Up
SET lock_timeout = '5s';
ALTER TABLE billing.invoices ALTER COLUMN currency SET NOT NULL;

-- +goose Down
SET lock_timeout = '5s';
ALTER TABLE billing.invoices ALTER COLUMN currency DROP NOT NULL;
