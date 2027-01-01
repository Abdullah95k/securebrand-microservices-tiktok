-- +goose NO TRANSACTION
-- +goose Up
-- Indexes no query needs, about 5 GB in production and written with every
-- row (2027-01-01: statistics never reset, 40 million comments, 12 million
-- people, 20 million media rows):
--   people_sec_uid_idx    1.76 GB, never used.
--   people_seen_idx       0.88 GB, never used: only tt.retention.
--                         authors_inactive_days (off) would read it. Without
--                         it a new last_seen_at no longer writes an index.
--   media_unscrubbed_idx  0.22 GB, never used: only tt.retention.
--                         media_rows_days (off) would read it.
--   media_comment_idx     0.03 GB, never used.
--   comments_thread_idx   2.32 GB, used 6 times: only an erasure looks
--                         comments up by post without the post's time, and
--                         it reads the whole table for the mentions anyway.
-- Kept although rarely or never used: those erasures, discovery or the API
-- look rows up by (people_user_idx, media_author_idx, media_user_idx,
-- media_post_idx), and people_username_idx, which the platform's list
-- script looks names up by.
DROP INDEX CONCURRENTLY IF EXISTS people_sec_uid_idx;
DROP INDEX CONCURRENTLY IF EXISTS people_seen_idx;
DROP INDEX CONCURRENTLY IF EXISTS media_unscrubbed_idx;
DROP INDEX CONCURRENTLY IF EXISTS media_comment_idx;
-- A partitioned table's index can't be dropped concurrently. The drop is
-- instant once it has the lock; writers queue behind it while it waits, so
-- it waits 2 s at a time and lets them through in between.
-- +goose StatementBegin
DO $$
BEGIN
    FOR try IN 1..60 LOOP
        BEGIN
            PERFORM set_config('lock_timeout', '2s', true);
            DROP INDEX IF EXISTS comments_thread_idx;
            RETURN;
        EXCEPTION WHEN lock_not_available THEN
            IF try = 60 THEN
                RAISE;
            END IF;
        END;
        PERFORM pg_sleep(3);
    END LOOP;
END
$$;
-- +goose StatementEnd

-- +goose Down
CREATE INDEX IF NOT EXISTS comments_thread_idx ON comments (post_id, created_at, comment_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS media_comment_idx ON media (comment_id) WHERE comment_id IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS media_unscrubbed_idx ON media (discovered_at) WHERE status IN ('deleted', 'expired') AND source_media_id <> '';
CREATE INDEX CONCURRENTLY IF NOT EXISTS people_seen_idx ON people (last_seen_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS people_sec_uid_idx ON people (sec_uid);
