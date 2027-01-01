package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/fakett"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/accounts"
)

// TestNeverFound registers accounts TikTok does not show and follows their
// checks (2027-01-01: 432 names answered 10221, "banned", were asked for
// every 2 h 45 min, and 112 secUids without a post had their empty year read
// as often):
//  1. a name that is not there, and one of a banned account, fail, each
//     check later than the last, and are checked weekly from the third on;
//  2. a secUid whose list is empty, and a private one, are checked daily;
//  3. none of them counts as the oldest unchecked account;
//  4. retire-unfound finds the first two alone, and only once they have been
//     missing long enough, and switches them off only when told to;
//  5. one that appears is stored and back on its interval.
func TestNeverFound(t *testing.T) {
	s := Start(t, Options{Spec: fakett.Spec{Seed: 11, Accounts: 5, PostsPerAccount: 2, MaxComments: 1, PostSpacing: 30 * time.Hour}})
	ctx := context.Background()
	accs := s.World.Accounts()
	banned, empty, private, known := accs[0], accs[1], accs[2], accs[3]
	s.World.Mutate(func() { banned.Gone, private.Private, empty.Posts = true, true, nil })
	sc := newSched(s)
	// Read first: the secUids' lists are asked for from a known account's page.
	sc.register(t, known)
	sc.tick(t)
	s.WaitPersisted(t, ctx)
	sc.register(t, banned, &fakett.Account{Username: "nobody_here"})
	for _, a := range []*fakett.Account{empty, private} {
		if _, err := s.DB.Exec(ctx, `INSERT INTO account_schedule (account_ref, interval_seconds, next_run_at) VALUES ($1, 9900, $2)`,
			"sec:"+a.SecUID, s.World.Clock()); err != nil {
			t.Fatal(err)
		}
	}
	const interval = 2*time.Hour + 45*time.Minute
	day := 24 * time.Hour
	type state struct {
		fails   int
		next    time.Duration
		since   *time.Time
		enabled bool
	}
	get := func(ref string) state {
		t.Helper()
		var st state
		var next time.Time
		if err := s.DB.QueryRow(ctx, `SELECT consecutive_failures, next_run_at, inactive_since, enabled FROM account_schedule
			WHERE account_ref = $1`, ref).Scan(&st.fails, &next, &st.since, &st.enabled); err != nil {
			t.Fatal(err)
		}
		st.next = next.Sub(s.World.Clock()).Round(time.Minute)
		return st
	}
	gone := []string{"u:nobody_here", "u:" + banned.Username}
	quiet := []string{"sec:" + empty.SecUID, "sec:" + private.SecUID}

	for i, want := range []time.Duration{interval, 2 * interval, 7 * day} {
		got := sc.tick(t)
		for _, ref := range gone {
			if j := got[ref]; j.status != "failed" || j.counters["requests"] != 1 {
				t.Errorf("check %d of %s: %+v", i+1, ref, j)
			}
			if st := get(ref); st.fails != i+1 || st.next != want || st.since == nil {
				t.Errorf("after check %d of %s: %+v, want next in %v", i+1, ref, st, want)
			}
		}
		if i == 0 {
			for _, ref := range quiet {
				if st := get(ref); got[ref].status != "completed" || st.next != day || st.fails != 0 || st.since == nil {
					t.Errorf("%s: %s, %+v", ref, got[ref].status, st)
				}
			}
			if st := get("u:" + known.Username); st.since != nil {
				t.Errorf("the known account: %+v", st)
			}
		}
		if i < 2 {
			s.World.Advance(want)
		}
	}
	// The oldest unchecked account is the known one alone.
	var oldest int
	if err := s.DB.QueryRow(ctx, `SELECT count(*) FROM account_schedule WHERE enabled AND inactive_since IS NULL`).Scan(&oldest); err != nil || oldest != 1 {
		t.Errorf("%d accounts count for the oldest check (%v), want 1", oldest, err)
	}

	retire := func(age time.Duration, apply bool) []accounts.Unfound {
		t.Helper()
		var seen int
		out, err := accounts.RetireUnfound(ctx, s.DB, accounts.RetireOptions{Checks: 3, MinAge: age, Apply: apply, Now: s.World.Clock(),
			Record: func(u []accounts.Unfound) error { seen = len(u); return nil }})
		if err != nil || seen != len(out) {
			t.Fatalf("retire: %v, recorded %d of %d", err, seen, len(out))
		}
		return out
	}
	if got := retire(3*day, true); len(got) != 0 {
		t.Errorf("retired after hours: %v", got)
	}
	if got := retire(time.Hour, false); len(got) != 2 || !get(gone[0]).enabled || !get(gone[1]).enabled {
		t.Errorf("counting alone: %v", got)
	}

	// The banned account is back, and the empty one posts.
	s.World.Mutate(func() { banned.Gone = false })
	s.World.AddPost(empty, 0)
	s.World.Advance(7 * day)
	sc.tick(t)
	for _, ref := range []string{gone[1], quiet[0]} {
		if st := get(ref); st.fails != 0 || st.since != nil || st.next > interval+interval/10 || st.next <= 0 {
			t.Errorf("%s is back: %+v", ref, st)
		}
	}
	got := retire(3*day, true)
	if len(got) != 1 || got[0].Ref != gone[0] || got[0].Checks != 4 || get(gone[0]).enabled || !get(gone[1]).enabled {
		t.Errorf("retired: %v", got)
	}
	for _, ref := range quiet {
		if !get(ref).enabled {
			t.Errorf("%s switched off", ref)
		}
	}
}
