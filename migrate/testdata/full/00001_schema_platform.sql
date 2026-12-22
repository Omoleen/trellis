-- +goose Up
CREATE SCHEMA platform;
CREATE TABLE platform.backfills (
    name         TEXT        PRIMARY KEY,
    status       TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'done')),
    rows_done    BIGINT      NOT NULL DEFAULT 0,
    locked_by    TEXT        NULL,
    locked_until TIMESTAMPTZ NULL,
    last_error   TEXT        NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ NULL
);
-- +goose Down
DROP SCHEMA platform CASCADE;
