-- +goose Up
-- Analysis's inputs to discovery (owner D-027, contracts v1.3.0 to v1.5.0).
--
-- discovery_keywords: where a keyword came from (owner: the API or a seed;
-- file: the platform's keyword-list Secret; analysis: a variant from
-- analysis.keyword_variants.v1, of the keyword variant_of names by its
-- contracts.KeywordID), and whether it is ambiguous (also a common word or
-- another name: it counts only beside other evidence). Arabizi variants
-- are language ar-Latn.
ALTER TABLE discovery_keywords
    ADD COLUMN source text NOT NULL DEFAULT 'owner' CHECK (source IN ('owner', 'file', 'analysis')),
    ADD COLUMN variant_of text,
    ADD COLUMN ambiguous boolean NOT NULL DEFAULT false,
    ADD COLUMN confidence real;
ALTER TABLE discovery_keywords DROP CONSTRAINT discovery_keywords_language_check;
ALTER TABLE discovery_keywords ADD CONSTRAINT discovery_keywords_language_check
    CHECK (language IN ('en', 'ar', 'ckb', 'kmr', 'ar-Latn'));
CREATE INDEX discovery_keywords_variant_idx ON discovery_keywords (variant_of) WHERE variant_of IS NOT NULL;

-- The version of each keyword's variants last applied (analysis grows it by
-- one each run; the highest is kept).
CREATE TABLE keyword_variant_sets (
    keyword_id  text PRIMARY KEY,
    version     bigint NOT NULL,
    applied_at  timestamptz NOT NULL DEFAULT now()
);

-- analysis.candidate_score.v1's score of a candidate: entry checks are
-- ordered by it (nothing is dropped for a low one; owner D-092).
ALTER TABLE discovery_candidates
    ADD COLUMN analysis_score real,
    ADD COLUMN analysis_band text,
    ADD COLUMN analysis_scored_at timestamptz;

-- +goose Down
ALTER TABLE discovery_candidates DROP COLUMN analysis_scored_at, DROP COLUMN analysis_band, DROP COLUMN analysis_score;
DROP TABLE keyword_variant_sets;
DELETE FROM discovery_keywords WHERE source = 'analysis' OR language = 'ar-Latn';
DROP INDEX discovery_keywords_variant_idx;
ALTER TABLE discovery_keywords DROP CONSTRAINT discovery_keywords_language_check;
ALTER TABLE discovery_keywords ADD CONSTRAINT discovery_keywords_language_check
    CHECK (language IN ('en', 'ar', 'ckb', 'kmr'));
ALTER TABLE discovery_keywords DROP COLUMN confidence, DROP COLUMN ambiguous, DROP COLUMN variant_of, DROP COLUMN source;
