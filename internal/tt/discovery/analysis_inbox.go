package discovery

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	analysisv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/analysis/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

// Analysis's compacted topics tks reads (contracts v1.3.0; owner D-027).
const (
	TopicKeywordVariants = "analysis.keyword_variants.v1"
	TopicCandidateScore  = "analysis.candidate_score.v1"
	// TopicDiscoveredKeywords is analysis's discovered search terms
	// (contracts v1.7.0; owner D-094).
	TopicDiscoveredKeywords = "analysis.discovered_keywords.v1"
)

// AnalysisInbox applies analysis's keyword variants and candidate scores.
type AnalysisInbox struct {
	DB *pgxpool.Pool
}

// Handle is the consumer's handler for one record of either topic.
func (in *AnalysisInbox) Handle(ctx context.Context, rec *kgo.Record) error {
	switch {
	case strings.HasSuffix(rec.Topic, TopicKeywordVariants):
		if rec.Value == nil {
			// A tombstone: the keyword left the list.
			return RemoveVariants(ctx, in.DB, string(rec.Key))
		}
		var kv analysisv1.KeywordVariants
		if err := proto.Unmarshal(rec.Value, &kv); err != nil {
			return nil // not a KeywordVariants: never retried
		}
		if kv.KeywordId == "" {
			kv.KeywordId = string(rec.Key)
		}
		_, err := ApplyVariants(ctx, in.DB, &kv)
		return err
	case strings.HasSuffix(rec.Topic, TopicDiscoveredKeywords):
		if rec.Value == nil {
			// A tombstone: stop searching it.
			return RemoveDiscovered(ctx, in.DB, string(rec.Key))
		}
		var dk analysisv1.DiscoveredKeyword
		if err := proto.Unmarshal(rec.Value, &dk); err != nil {
			return nil
		}
		if dk.KeywordId == "" {
			dk.KeywordId = string(rec.Key)
		}
		_, err := ApplyDiscovered(ctx, in.DB, &dk, time.Now().UTC())
		return err
	case strings.HasSuffix(rec.Topic, TopicCandidateScore):
		if rec.Value == nil {
			return nil
		}
		var cs analysisv1.CandidateScore
		if err := proto.Unmarshal(rec.Value, &cs); err != nil {
			return nil
		}
		_, err := ApplyScore(ctx, in.DB, string(rec.Key), &cs)
		return err
	}
	return nil
}

// KeywordFileLoader loads the keyword file when it changes (the Secret's mounted
// file is replaced in place when the Secret changes).
type KeywordFileLoader struct {
	DB   *pgxpool.Pool
	Path string

	mu   sync.Mutex
	last time.Time
	size int64
}

// Tick loads the file if it is new or changed since the last load.
func (k *KeywordFileLoader) Tick(ctx context.Context) error {
	if k.Path == "" {
		return nil
	}
	st, err := os.Stat(k.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // not mounted (yet)
		}
		return err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if st.ModTime().Equal(k.last) && st.Size() == k.size {
		return nil
	}
	res, err := LoadKeywordFile(ctx, k.DB, k.Path)
	if err != nil {
		return err
	}
	k.last, k.size = st.ModTime(), st.Size()
	slog.Info("discovery: keyword file loaded", "lines", res.Lines, "added", res.Added, "updated", res.Updated, "skipped", res.Skipped)
	return nil
}
