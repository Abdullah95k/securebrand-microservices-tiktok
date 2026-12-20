package discovery

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	contracts "github.com/abdullah95k/securebrand-contracts"
	analysisv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/analysis/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Keyword sources (discovery_keywords.source).
const (
	KeywordOwner    = "owner"
	KeywordFile     = "file"
	KeywordAnalysis = "analysis"
)

// FileResult is what loading the keyword file did.
type FileResult struct {
	Lines, Added, Updated, Skipped int
}

// LoadKeywordFile loads the platform's keyword list (Secret keyword-list,
// keywords.tsv: "term<TAB>language[<TAB>group]", read with
// contracts.ParseKeywordLine so every service derives the same keyword IDs;
// owner D-027). A new term is added enabled; a term already listed takes
// the file's group (its KeywordID then matches analysis's) and keeps its
// enabled state. Languages tks does not search in are skipped.
func LoadKeywordFile(ctx context.Context, db DB, path string) (FileResult, error) {
	var res FileResult
	// The path is the deployment's own setting (tt.discovery.keywords_file),
	// never a request's.
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return res, err
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		term, lang, group, ok := contracts.ParseKeywordLine(sc.Text())
		if !ok {
			continue
		}
		res.Lines++
		n, err := checkTerm(term, lang)
		if err != nil {
			res.Skipped++
			continue
		}
		var inserted bool
		if err := db.QueryRow(ctx, `INSERT INTO discovery_keywords (term, normalized, language, grp, enabled, source)
			VALUES ($1, $2, $3, $4, true, 'file')
			ON CONFLICT (normalized, language) DO UPDATE SET grp = EXCLUDED.grp, updated_at = now(),
				source = CASE WHEN discovery_keywords.source = 'analysis' THEN 'file' ELSE discovery_keywords.source END,
				variant_of = CASE WHEN discovery_keywords.source = 'analysis' THEN NULL ELSE discovery_keywords.variant_of END,
				ambiguous = CASE WHEN discovery_keywords.source = 'analysis' THEN false ELSE discovery_keywords.ambiguous END
			RETURNING xmax = 0`, term, n, lang, group).Scan(&inserted); err != nil {
			return res, fmt.Errorf("keyword file: %s %q: %w", lang, term, err)
		}
		if inserted {
			res.Added++
		} else {
			res.Updated++
		}
	}
	return res, sc.Err()
}

// variantLanguage maps a variant's language to the keyword list's.
func variantLanguage(l string) string {
	switch strings.ToLower(l) {
	case "ar-latn":
		return "ar-Latn"
	case "en", "ar", "ckb", "kmr":
		return strings.ToLower(l)
	}
	return ""
}

// ApplyVariants replaces one keyword's analysis variants with kv's
// (analysis.keyword_variants.v1; owner D-027), unless a higher version of
// them was applied already. Each variant is a keyword of its own, source
// analysis, variant_of the keyword's ID, ambiguous as analysis says; a
// spelling the list already holds is left as it is. It returns how many
// variants it stored.
func ApplyVariants(ctx context.Context, db *pgxpool.Pool, kv *analysisv1.KeywordVariants) (int, error) {
	id := kv.GetKeywordId()
	if id == "" {
		return 0, nil
	}
	n := 0
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		var applied bool
		if err := tx.QueryRow(ctx, `INSERT INTO keyword_variant_sets (keyword_id, version) VALUES ($1, $2)
			ON CONFLICT (keyword_id) DO UPDATE SET version = EXCLUDED.version, applied_at = now()
				WHERE keyword_variant_sets.version <= EXCLUDED.version
			RETURNING true`, id, int64(kv.GetVersion())).Scan(&applied); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil // an older version than the one applied
			}
			return err
		}
		if err := removeVariants(ctx, tx, id); err != nil {
			return err
		}
		for _, v := range kv.GetVariants() {
			lang := variantLanguage(v.GetLanguage())
			if lang == "" {
				continue
			}
			norm, err := checkTerm(v.GetSpelling(), lang)
			if err != nil {
				continue
			}
			tag, err := tx.Exec(ctx, `INSERT INTO discovery_keywords (term, normalized, language, grp, enabled, source, variant_of,
					ambiguous, confidence)
				VALUES ($1, $2, $3, $4, true, 'analysis', $5, $6, $7) ON CONFLICT (normalized, language) DO NOTHING`,
				strings.TrimSpace(v.GetSpelling()), norm, lang, kv.GetGroup(), id, v.GetAmbiguous(), v.GetConfidence())
			if err != nil {
				return err
			}
			n += int(tag.RowsAffected())
		}
		return nil
	})
	return n, err
}

// RemoveVariants drops one keyword's analysis variants (a tombstone on
// analysis.keyword_variants.v1: the keyword left the list).
func RemoveVariants(ctx context.Context, db *pgxpool.Pool, keywordID string) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if err := removeVariants(ctx, tx, keywordID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM keyword_variant_sets WHERE keyword_id = $1`, keywordID)
		return err
	})
}

// removeVariants deletes keywordID's analysis variants and stops the search
// targets made from them.
func removeVariants(ctx context.Context, tx pgx.Tx, keywordID string) error {
	if _, err := tx.Exec(ctx, `UPDATE discovery_targets t SET enabled = false FROM discovery_keywords k
		WHERE t.source = 'search' AND t.key = k.id::text AND k.source = 'analysis' AND k.variant_of = $1`, keywordID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM discovery_keywords WHERE source = 'analysis' AND variant_of = $1`, keywordID)
	return err
}

// ApplyScore stores analysis's score of a TikTok candidate
// (analysis.candidate_score.v1, keyed as the candidate: "tt/<ref>"). Entry
// checks are ordered by it (Claim); nothing is dropped for a low score.
// It reports whether a candidate took it.
func ApplyScore(ctx context.Context, db DB, key string, cs *analysisv1.CandidateScore) (bool, error) {
	if cs.GetTargetPlatform() != "tt" {
		return false, nil
	}
	ref, ok := strings.CutPrefix(key, "tt/")
	if !ok || ref == "" || cs.GetRelevance().Score == nil {
		return false, nil
	}
	at := time.Now().UTC()
	if cs.GetScoredAt() != nil {
		at = cs.GetScoredAt().AsTime()
	}
	tag, err := db.Exec(ctx, `UPDATE discovery_candidates SET analysis_score = $2, analysis_band = nullif($3, ''),
			analysis_scored_at = $4
		WHERE account_ref = $1 AND (analysis_scored_at IS NULL OR analysis_scored_at <= $4)`,
		ref, cs.GetRelevance().GetScore(), cs.GetBand(), at)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}
