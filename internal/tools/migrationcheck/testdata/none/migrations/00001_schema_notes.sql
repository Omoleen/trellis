-- An app without tenants (tenancy: none): no tenant_id, no RLS, plain keys.
-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'notes_rw') THEN
        CREATE ROLE notes_rw NOLOGIN;
    END IF;
END
$$;
-- +goose StatementEnd
CREATE SCHEMA notes;
CREATE TABLE notes.notebooks (
    id   UUID PRIMARY KEY,
    name TEXT NOT NULL
);
CREATE TABLE notes.notes (
    id          UUID PRIMARY KEY,
    notebook_id UUID NOT NULL REFERENCES notes.notebooks (id),
    body        TEXT NOT NULL
);

-- +goose Down
DROP SCHEMA notes CASCADE;
