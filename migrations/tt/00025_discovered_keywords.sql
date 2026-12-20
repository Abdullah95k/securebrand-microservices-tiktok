-- +goose Up
-- Discovered keywords (owner D-094, REQ-027; contracts v1.7.0): extra
-- search terms analysis finds next to tracked brands
-- (analysis.discovered_keywords.v1). They are keywords with source
-- 'discovered', variant_of their own contracts.KeywordID (reported on a
-- match), confidence their score, and expires_at unless pinned: an expired
-- one is turned off until a newer record extends it.
ALTER TABLE discovery_keywords DROP CONSTRAINT discovery_keywords_source_check;
ALTER TABLE discovery_keywords ADD CONSTRAINT discovery_keywords_source_check
    CHECK (source IN ('owner', 'file', 'analysis', 'discovered'));
ALTER TABLE discovery_keywords ADD COLUMN expires_at timestamptz;
CREATE INDEX discovery_keywords_expiry_idx ON discovery_keywords (expires_at) WHERE expires_at IS NOT NULL AND enabled;

-- The version of each discovered keyword last applied (the highest is kept).
CREATE TABLE discovered_keyword_versions (
    keyword_id  text PRIMARY KEY,
    version     bigint NOT NULL,
    applied_at  timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE discovered_keyword_versions;
DELETE FROM discovery_keywords WHERE source = 'discovered';
DROP INDEX discovery_keywords_expiry_idx;
ALTER TABLE discovery_keywords DROP COLUMN expires_at;
ALTER TABLE discovery_keywords DROP CONSTRAINT discovery_keywords_source_check;
ALTER TABLE discovery_keywords ADD CONSTRAINT discovery_keywords_source_check
    CHECK (source IN ('owner', 'file', 'analysis'));
