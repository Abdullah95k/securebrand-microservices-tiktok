package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/store"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// Only posts read to the end, with many comments and few of them stored,
// are read again: marked, and their account's year's walk due. A dry run
// changes nothing.
func TestRecheckShort(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	ckpt := checkpoint.New(testenv.Redis(t))
	if _, err := ttstore.EnsurePartitions(ctx, e.db, time.Now().UTC(),
		store.PartitionWindow{MonthsBack: 1, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	for _, u := range []int64{74, 75} {
		e.exec(t, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status) VALUES ($1, 'S' || $1::bigint::text, 'n' || $1::bigint::text, decode(lpad($1::bigint::text, 4, '0'), 'hex'), 'active')`, u)
		e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, walks)
			VALUES ('id:' || $1::bigint::text, $1, 9900, now(), now(), jsonb_build_object('31536000', now(), '2592000', now()))`, u)
	}
	for _, p := range []struct {
		id, user, count int64
		state           string
	}{{1, 74, 200, "complete"}, {2, 74, 300, "complete"}, {3, 74, 200, "partial"}, {4, 75, 50, "complete"}} {
		e.exec(t, `INSERT INTO posts (post_id, user_id, kind, created_at, status, comment_count, comments_state, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, 'video', date_trunc('month', now()), 'visible', $3, $4, '\x01', now(), now())`, p.id, p.user, p.count, p.state)
	}
	o := RecheckOptions{MinComments: 100, Below: 0.8, DryRun: true, Walks: e.cfg.TT.Freshness.MetricsWalks}
	due := func() (n int) {
		t.Helper()
		if err := e.db.QueryRow(ctx, `SELECT count(*) FROM account_schedule WHERE NOT walks ? '31536000' AND walks ? '2592000'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	res, err := RecheckShort(ctx, e.db, ckpt, o)
	if err != nil {
		t.Fatal(err)
	}
	if res.Posts != 2 || res.Accounts != 1 || res.Reported != 500 || res.Stored != 0 || due() != 0 || ckpt.Incomplete(ctx, 1) != "" {
		t.Fatalf("dry run: %+v, %d accounts due", res, due())
	}
	o.DryRun, o.PerAccount = false, 1
	if res, err = RecheckShort(ctx, e.db, ckpt, o); err != nil || res.Posts != 1 || res.Due != 1 {
		t.Fatalf("one post an account: %+v %v", res, err)
	}
	o.PerAccount = 0
	if res, err = RecheckShort(ctx, e.db, ckpt, o); err != nil || res.Posts != 2 || res.Due != 1 || due() != 1 {
		t.Fatalf("all: %+v %v, %d accounts due", res, err, due())
	}
	for id, want := range map[int64]bool{1: true, 2: true, 3: false, 4: false} {
		if got := ckpt.Incomplete(ctx, id) != ""; got != want {
			t.Errorf("post %d marked: %v, want %v", id, got, want)
		}
	}
}
