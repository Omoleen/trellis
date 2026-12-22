-- Core roles and the platform schema (BASE §3.1). Roles are server-wide, so
-- every CREATE ROLE is guarded. Passwords are set outside migrations.
-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_rw') THEN
        CREATE ROLE app_rw LOGIN NOINHERIT NOBYPASSRLS;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'platform_client') THEN
        CREATE ROLE platform_client NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'platform_rw') THEN
        CREATE ROLE platform_rw NOLOGIN;
    END IF;
END
$$;
-- +goose StatementEnd
-- The platform's own transactions (dispatcher, scheduler, retention) also
-- enqueue jobs, so platform_rw holds platform_client's privileges.
GRANT platform_client TO platform_rw;
GRANT platform_rw TO app_rw;
CREATE SCHEMA platform;
GRANT USAGE ON SCHEMA platform TO platform_client, platform_rw;

-- +goose Down
DROP SCHEMA platform CASCADE;
-- Roles are server-wide and may serve other databases: they are not dropped.
