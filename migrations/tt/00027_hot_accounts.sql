-- +goose Up
-- HOT accounts (owner D-088): the accounts clients watch, asked for on
-- registry.account_request.v1. hot_requested_at is when HOT was first asked
-- (NULL: not asked); hot is whether the account gets the HOT schedule now,
-- set by the leader for the first tt.hot.max_accounts of them
-- (internal/tt/hot). interval_seconds keeps the account's own interval, so
-- leaving HOT restores it. Which accounts are HOT is confidential: it is
-- never logged and not in the API.
ALTER TABLE account_schedule
    ADD COLUMN hot_requested_at timestamptz,
    ADD COLUMN hot boolean NOT NULL DEFAULT false;
CREATE INDEX account_schedule_hot_idx ON account_schedule (hot_requested_at) WHERE hot_requested_at IS NOT NULL;

-- +goose Down
DROP INDEX account_schedule_hot_idx;
ALTER TABLE account_schedule DROP COLUMN hot, DROP COLUMN hot_requested_at;
