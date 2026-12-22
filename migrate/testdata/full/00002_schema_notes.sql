-- Test fixture only: app schema files may not insert (M2, checked in CI).
-- +goose Up
CREATE TABLE public.notes (id SERIAL PRIMARY KEY, body TEXT NOT NULL, upper TEXT NULL);
INSERT INTO public.notes (body) SELECT 'note ' || g FROM generate_series(1, 95) g;
-- +goose Down
DROP TABLE public.notes;
