-- +goose Up
-- Erasure (owner D-098): the handles and secUids of erased accounts as
-- keyed hashes (the author key's secret), no plain value, so that a raw
-- answer naming one only that way is recognised before it is kept.
CREATE TABLE erased_names (
    name_key          bytea PRIMARY KEY,
    stand_in_user_id  bigint NOT NULL
);
CREATE INDEX erased_names_stand_in_idx ON erased_names (stand_in_user_id);

-- A sound's cover carried the account of the post it was first seen on, not
-- of the sound's maker. It keeps the account only where that account made the
-- sound as far as tks can tell: an original under the account's own name.
UPDATE media m SET user_id = NULL
WHERE m.kind = 'music_cover' AND m.user_id > 0 AND NOT EXISTS (
    SELECT 1 FROM music s JOIN accounts a ON a.user_id = m.user_id
    WHERE s.music_id = m.music_id AND s.original
      AND lower(btrim(s.author_name)) IN (lower(btrim(a.nickname)), lower(a.username)));

-- +goose Down
DROP TABLE erased_names;
