-- +require-backfill 00009_data_not_yet
-- +goose Up
ALTER TABLE orders.lines ADD COLUMN note TEXT;
CREATE INDEX lines_note ON orders.lines (note);
SET lock_timeout = '30s';
ALTER TABLE orders.lines ADD COLUMN other TEXT;
