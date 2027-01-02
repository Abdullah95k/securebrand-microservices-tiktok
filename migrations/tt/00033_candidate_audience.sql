-- +goose Up
-- How large a found account's audience is, from the posts its entry check
-- read: comments and views a day over the last 30 days (discovery.audience).
-- NULL until it is worked out; tt.discovery.order: audience adds the largest
-- first. No rewrite: both are added empty.
ALTER TABLE discovery_candidates
    ADD COLUMN comments_per_day double precision,
    ADD COLUMN views_per_day double precision;

-- +goose Down
ALTER TABLE discovery_candidates DROP COLUMN views_per_day, DROP COLUMN comments_per_day;
