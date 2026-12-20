package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/discovery"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// tt.discovery.tier_max_running holds the sources on a tier (search and
// feed on the owner's tablet) to that many reads running fleet-wide; the
// other sources are claimed as before (owner D-096).
func TestClaimCapped(t *testing.T) {
	ctx := context.Background()
	db, err := ttstore.Open(ctx, testenv.EmptyPostgres(t), 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := ttstore.MigrateUp(ctx, db); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.TT.Discovery.Search.Tier, cfg.TT.Discovery.Feed.Tier = "tablet_iq", "tablet_iq"
	cfg.TT.Discovery.TierMaxRunning = map[string]int{"tablet_iq": 1}
	past := time.Now().Add(-time.Hour)
	for _, q := range []string{
		`INSERT INTO discovery_targets (source, key, name, origin, next_read_at) VALUES ('search', '1', 'a', 'keyword', $1)`,
		`INSERT INTO discovery_targets (source, key, name, origin, next_read_at) VALUES ('search', '2', 'b', 'keyword', $1)`,
		`INSERT INTO discovery_targets (source, key, name, origin, next_read_at) VALUES ('feed', 'day', 'feed', 'feed', $1)`,
		`INSERT INTO discovery_targets (source, key, name, origin, next_read_at) VALUES ('hashtag', 't1', 't1', 'keyword', $1)`,
		`INSERT INTO discovery_targets (source, key, name, origin, next_read_at) VALUES ('hashtag', 't2', 't2', 'keyword', $1)`,
	} {
		if _, err := db.Exec(ctx, q, past); err != nil {
			t.Fatal(err)
		}
	}
	s := &Discovery{D: &discovery.Discoverer{DB: db, Cfg: cfg}}
	sources := []string{discovery.SourceSearch, discovery.SourceFeed, discovery.SourceHashtag}
	got, err := s.claimCapped(ctx, sources, 10)
	if err != nil {
		t.Fatal(err)
	}
	on := 0
	for _, g := range got {
		if g.Source == discovery.SourceSearch || g.Source == discovery.SourceFeed {
			on++
		}
	}
	if on != 1 || len(got) != 3 {
		t.Fatalf("claimed %d (%d on the tablet), want 3 with 1 on the tablet: %+v", len(got), on, got)
	}
	// One tablet read running: none more until it ends.
	if _, err := db.Exec(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, account_ref, params, status) VALUES ($1, 'discover', 2, 'search', '', '{}', 'running')`,
		uuid.New()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `UPDATE discovery_targets SET next_read_at = $1`, past); err != nil {
		t.Fatal(err)
	}
	got, err = s.claimCapped(ctx, sources, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range got {
		if g.Source == discovery.SourceSearch || g.Source == discovery.SourceFeed {
			t.Fatalf("a second tablet read while one runs: %+v", g)
		}
	}
}
