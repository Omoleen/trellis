-- Expand (M7): the column is nullable until every row has a value.
-- +goose Up
SET lock_timeout = '5s';
ALTER TABLE billing.invoices ADD COLUMN currency TEXT NULL;

-- +goose Down
SET lock_timeout = '5s';
ALTER TABLE billing.invoices DROP COLUMN currency;
