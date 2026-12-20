-- +goose Up
-- Commenters on topic posts (owner D-027, 2026-12-20; source "topic"):
-- posts discovery found by keyword search or hashtag, whose comments are
-- read once (a "topic" job: one post's comments and replies) so their
-- commenters are found as the source commenter, as on monitored accounts'
-- posts. One row a post: when its read started, and which job read it.
CREATE TABLE topic_reads (
    post_id     bigint PRIMARY KEY,
    user_id     bigint NOT NULL,
    job_id      uuid NOT NULL,
    started_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX topic_reads_job_idx ON topic_reads (job_id);
-- The posts the round picks from, the most commented first.
CREATE INDEX posts_topic_idx ON posts (comment_count DESC NULLS LAST, post_id)
    WHERE discovered_via IN ('search', 'hashtag') AND status = 'visible';

-- +goose Down
DROP INDEX posts_topic_idx;
DROP TABLE topic_reads;
