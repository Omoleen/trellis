-- +platform-table a write-only sink shared by every tenant; no tenant reads it
-- +goose Up
CREATE TABLE billing.export_log (id BIGINT PRIMARY KEY, at TIMESTAMPTZ NOT NULL);
