-- +require-backfill 00003_data_fill_upper_test
-- +goose Up
ALTER TABLE public.notes ALTER COLUMN upper SET NOT NULL;
-- +goose Down
ALTER TABLE public.notes ALTER COLUMN upper DROP NOT NULL;
