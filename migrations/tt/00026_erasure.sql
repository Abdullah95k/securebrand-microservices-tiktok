-- +goose Up
-- Erasure of personal data (owner D-098, contracts v1.8.0): a person's
-- account profile, history, pictures and labels go; their posts, comments
-- and media stay under the replacement ID lifecycle.erasure.v1 carries.
-- This replaces the delete-everything path removed on 1 Nov (00003).
--
-- One row per erased account, keyed by its author_key (HMAC-SHA256 of its
-- user id under tks's secret): the suppression entry. stand_in_user_id is
-- the negative id that takes the subject's place in schema tt's bigint
-- columns, stand_in_key the author key of that id; both follow from
-- replacement_id alone. pending_user_id is the subject's own id while the
-- request waits to be applied (mode record, or the leader has not run it
-- yet), and NULL once applied: after that nothing in schema tt names the
-- subject but this keyed hash.
CREATE TABLE erasures (
    subject_key       bytea PRIMARY KEY,
    replacement_id    text NOT NULL,
    stand_in_user_id  bigint NOT NULL CHECK (stand_in_user_id < 0),
    stand_in_key      bytea NOT NULL,
    pending_user_id   bigint,
    event_id          text NOT NULL,
    request_id        text NOT NULL,
    owner_order_ref   text NOT NULL,
    requested_at      timestamptz,
    received_at       timestamptz NOT NULL DEFAULT now(),
    -- The rows the request changes (record mode) or changed (apply), by
    -- table and action: counts only.
    counts            jsonb,
    counted_at        timestamptz,
    applied_at        timestamptz,
    -- A second pass a while after applying catches what the persister
    -- wrote while the first ran.
    rechecked_at      timestamptz
);
CREATE UNIQUE INDEX erasures_stand_in_idx ON erasures (stand_in_user_id);
CREATE INDEX erasures_pending_idx ON erasures (received_at) WHERE pending_user_id IS NOT NULL;

-- +goose Down
DROP TABLE erasures;
