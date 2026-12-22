-- +goose Up
-- Erasure (owner D-098), completed: each request is answered on
-- lifecycle.erasure_outcomes.v1 (contracts v1.15.0), and an erased
-- account's original sounds lose their maker's name.
--
-- held: some pass found something of the subject (answered DONE, else
-- NOTHING_HELD). It stays true through a replay, which finds nothing left.
ALTER TABLE erasures ADD COLUMN held boolean NOT NULL DEFAULT false;
-- pending_names: the subject's secUids and handles, which some kept raw
-- answers name them by; gone with pending_user_id once the request is done.
ALTER TABLE erasures ADD COLUMN pending_names text[];

-- Requests tks refuses, answered REFUSED once erasures are applied (none is
-- answered in record mode). The subject is never kept.
CREATE TABLE erasure_refusals (
    request_id   text PRIMARY KEY,
    reason       text NOT NULL CHECK (reason IN ('invalid', 'replacement_taken')),
    received_at  timestamptz NOT NULL DEFAULT now(),
    sent_at      timestamptz
);
CREATE INDEX erasure_refusals_unsent_idx ON erasure_refusals (received_at) WHERE sent_at IS NULL;

-- Original sounds of erased accounts: TikTok names a sound after its maker
-- and often shows their picture as its cover. Title, name and cover are
-- never stored for these again; the sound and its id stay.
CREATE TABLE cleared_sounds (
    music_id          bigint PRIMARY KEY,
    stand_in_user_id  bigint NOT NULL,
    cleared_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX cleared_sounds_stand_in_idx ON cleared_sounds (stand_in_user_id);

-- +goose Down
DROP TABLE cleared_sounds;
DROP TABLE erasure_refusals;
ALTER TABLE erasures DROP COLUMN pending_names;
ALTER TABLE erasures DROP COLUMN held;
