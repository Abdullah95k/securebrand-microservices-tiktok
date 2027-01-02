-- +goose NO TRANSACTION
-- +goose Up
-- top: the comment was read as one of TikTok's top ones, the post's others
-- left out (light following; content.comment.v1's selection TOP). NULL for
-- every comment of a whole read. Added empty, without a rewrite; it only
-- needs the table's lock for a moment, so it waits 2 s at a time and lets
-- the writers queued behind it through in between.
-- +goose StatementBegin
DO $$
BEGIN
    FOR try IN 1..60 LOOP
        BEGIN
            PERFORM set_config('lock_timeout', '2s', true);
            ALTER TABLE comments ADD COLUMN IF NOT EXISTS top boolean;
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
ALTER TABLE comments DROP COLUMN IF EXISTS top;
