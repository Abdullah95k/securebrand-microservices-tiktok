package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/store"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// A video count that falls by many posts makes the year's walk due, once: a
// walk that ended after the fall has covered it. Small changes, rises and
// accounts not in the schedule do nothing.
func TestWalkAfterDrops(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := ttstore.EnsurePartitions(ctx, e.db, now, store.PartitionWindow{MonthsBack: 1, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	for _, a := range []struct {
		uid    int64
		counts []int64
		walked time.Duration // before now
		due    bool
	}{
		{81, []int64{300, 250}, 48 * time.Hour, true},      // many
		{82, []int64{12, 8}, 48 * time.Hour, true},         // a third of a small account
		{83, []int64{300, 296}, 48 * time.Hour, false},     // a few of many
		{84, []int64{250, 300}, 48 * time.Hour, false},     // more posts
		{85, []int64{300, 250}, 30 * time.Minute, false},   // walked since
		{86, []int64{300, 250, 251}, 48 * time.Hour, true}, // posted again since
	} {
		e.exec(t, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status) VALUES ($1, 'S' || $1::bigint::text, 'n' || $1::bigint::text, decode(lpad($1::bigint::text, 4, '0'), 'hex'), 'active')`, a.uid)
		e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, walks)
			VALUES ('id:' || $1::bigint::text, $1, 9900, now(), now(), jsonb_build_object('31536000', $2::timestamptz, '2592000', now()))`, a.uid, now.Add(-a.walked))
		for i, n := range a.counts {
			e.exec(t, `INSERT INTO account_snapshots (user_id, captured_at, video_count) VALUES ($1, $2, $3)`,
				a.uid, now.Add(-time.Duration(len(a.counts)-i)*time.Hour), n)
		}
		p := &Planner{DB: e.db, Cfg: e.cfg}
		n, err := p.WalkAfterDrops(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if (n == 1) != a.due {
			t.Errorf("counts %v, walked %s ago: %d accounts due, want %v", a.counts, a.walked, n, a.due)
		}
		if again, err := p.WalkAfterDrops(ctx); err != nil || again != 0 {
			t.Errorf("counts %v: due twice (%d, %v)", a.counts, again, err)
		}
	}
}
