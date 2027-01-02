-- +goose Up
-- Light following (owner D-232; scheduler.Levels, tt.light).
--
-- important: the platform marked the account (the API's `important`): it is
-- always followed fully. following: full or light, NULL until it is worked
-- out. below_since: since when a fully followed account is below the line;
-- it goes down after tt.light.down_after. slow_interval_seconds: the longer
-- list interval of a light account that hardly posts, NULL for the others.
-- No rewrite: the boolean has a constant default.
ALTER TABLE account_schedule
    ADD COLUMN important boolean NOT NULL DEFAULT false,
    ADD COLUMN following text CHECK (following IN ('full', 'light')),
    ADD COLUMN below_since timestamptz,
    ADD COLUMN slow_interval_seconds integer;

-- +goose Down
ALTER TABLE account_schedule DROP COLUMN slow_interval_seconds, DROP COLUMN below_since, DROP COLUMN following, DROP COLUMN important;
