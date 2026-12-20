package scheduler

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

func scoreConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Scheduler.Score.Enabled = true
	return cfg
}

// The score's parts and tiers: a big, active owner's account is T0; a
// small, quiet one is the last tier whatever its reach; a discovered
// account's relevance is its Iraq score over the pass mark.
func TestScore(t *testing.T) {
	cfg := scoreConfig(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	recent := now.Add(-time.Hour)
	old := now.Add(-200 * 24 * time.Hour)
	half, low := 1.0, 0.2
	for name, tc := range map[string]struct {
		f    ScoreFacts
		tier string
		min  float64
		max  float64
	}{
		"big active owner":      {ScoreFacts{Followers: 5_000_000, Posts: 42, Newest: &recent, Active: true, Owner: true}, "T0", 0.9, 1},
		"small weekly owner":    {ScoreFacts{Followers: 900, Posts: 2, Newest: &recent, Active: true, Owner: true}, "T1", 0.5, 0.75},
		"qualified discovered":  {ScoreFacts{Followers: 20_000, Posts: 14, Newest: &recent, Active: true, IraqScore: &half}, "T0", 0.75, 0.9},
		"low relevance":         {ScoreFacts{Followers: 300, Posts: 1, Newest: &recent, Active: true, IraqScore: &low}, "T3", 0, 0.25},
		"quiet big owner":       {ScoreFacts{Followers: 9_000_000, Posts: 0, Newest: &old, Active: true, Owner: true}, "T3", 0.5, 1},
		"private owner":         {ScoreFacts{Followers: 10_000, Posts: 5, Newest: &recent, Active: false, Owner: true}, "T3", 0, 1},
		"never posted, unknown": {ScoreFacts{}, "T3", 0, 0.01},
	} {
		score, parts, tier := Score(tc.f, cfg, now)
		if tier != tc.tier || score < tc.min || score > tc.max {
			t.Errorf("%s: %.3f %s %+v, want %s in [%.2f, %.2f]", name, score, tier, parts, tc.tier, tc.min, tc.max)
		}
	}
}

// The scorer sets the tiers of due accounts in the database and leaves
// those scored recently.
func TestScorer(t *testing.T) {
	ctx := context.Background()
	db, err := ttstore.Open(ctx, testenv.EmptyPostgres(t), 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := ttstore.MigrateUp(ctx, db); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec(`INSERT INTO accounts (user_id, sec_uid, author_key, follower_count, status) VALUES
		(1, 's1', '\x01', 4000000, 'active'), (2, 's2', '\x02', 150, 'active'), (3, 's3', '\x03', 80000, 'private')`)
	exec(`INSERT INTO account_schedule (account_ref, user_id, origin, interval_seconds, next_run_at, admitted_at) VALUES
		('id:1', 1, 'owner', 10800, $1, $1), ('id:2', 2, 'discovery', 10800, $1, $1), ('id:3', 3, 'owner', 10800, $1, $1)`, now)
	exec(`INSERT INTO discovery_candidates (account_ref, user_id, state, score, schedule_ref, first_seen_at, last_seen_at)
		VALUES ('sec:s2', 2, 'added', 0.1, 'id:2', $1, $1)`, now)
	for i := 0; i < 30; i++ {
		exec(`INSERT INTO post_index (post_id, user_id, created_at, kind) VALUES ($1, 1, $2, 'video')`,
			7400000000000000000+int64(i), now.Add(-time.Duration(i)*6*time.Hour))
	}
	exec(`INSERT INTO post_index (post_id, user_id, created_at, kind) VALUES (7400000000000000100, 2, $1, 'video')`, now.Add(-48*time.Hour))
	s := &Scorer{DB: db, Cfg: scoreConfig(t), Now: func() time.Time { return now }}
	n, err := s.Tick(ctx)
	if err != nil || n != 3 {
		t.Fatalf("scored %d, %v", n, err)
	}
	want := map[string]string{"id:1": "T0", "id:2": "T3", "id:3": "T3"}
	rows, err := db.Query(ctx, `SELECT account_ref, tier, score, score_parts FROM account_schedule`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var ref, tier string
		var score float64
		var raw []byte
		if err := rows.Scan(&ref, &tier, &score, &raw); err != nil {
			t.Fatal(err)
		}
		var parts ScoreParts
		_ = json.Unmarshal(raw, &parts)
		if tier != want[ref] {
			t.Errorf("%s: %s (%.3f %+v), want %s", ref, tier, score, parts, want[ref])
		}
		if ref == "id:3" && !parts.Quiet {
			t.Errorf("a private account is not quiet: %+v", parts)
		}
	}
	rows.Close()
	if n, err := s.Tick(ctx); err != nil || n != 0 {
		t.Fatalf("scored again at once: %d, %v", n, err)
	}
	s.Now = func() time.Time { return now.Add(2 * time.Hour) }
	if n, err := s.Tick(ctx); err != nil || n != 3 {
		t.Fatalf("an hour on: %d, %v", n, err)
	}
}
