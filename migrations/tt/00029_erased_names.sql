-- +goose Up
-- Erasure (owner D-098): the handles and secUids of erased accounts as
-- keyed hashes (the author key's secret), no plain value, so that a raw
-- answer naming one only that way is recognised before it is kept.
CREATE TABLE erased_names (
    name_key          bytea PRIMARY KEY,
    stand_in_user_id  bigint NOT NULL
);
CREATE INDEX erased_names_stand_in_idx ON erased_names (stand_in_user_id);

-- +goose Down
DROP TABLE erased_names;
