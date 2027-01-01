-- +goose NO TRANSACTION
-- +goose Up
-- The sweeper reads acknowledgements by time, so that it finds the files
-- every consumer is done with without reading every ready file (2027-01-01:
-- 10 million of them, for each 100 files it deleted). Built beside running
-- writes; a build that failed half way is dropped and made again.
DROP INDEX CONCURRENTLY IF EXISTS media_acks_time_idx;
CREATE INDEX CONCURRENTLY media_acks_time_idx ON media_acks (acked_at, media_id);

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS media_acks_time_idx;
