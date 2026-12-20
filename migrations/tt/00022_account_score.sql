-- +goose Up
-- The account score (owner D-027, 2026-12-20): reach, relevance and
-- activity, which set account_schedule.tier (scheduler.score). parts keeps
-- the three for the review page and the API.
ALTER TABLE account_schedule
    ADD COLUMN score real,
    ADD COLUMN score_parts jsonb,
    ADD COLUMN scored_at timestamptz;
CREATE INDEX account_schedule_scored_idx ON account_schedule (scored_at NULLS FIRST) WHERE enabled;
-- The planner takes due accounts by tier, then by when they were due.
CREATE INDEX account_schedule_due_tier_idx ON account_schedule (tier, next_run_at)
    WHERE enabled AND admitted_at IS NOT NULL;

-- +goose Down
DROP INDEX account_schedule_due_tier_idx;
DROP INDEX account_schedule_scored_idx;
ALTER TABLE account_schedule DROP COLUMN scored_at, DROP COLUMN score_parts, DROP COLUMN score;
