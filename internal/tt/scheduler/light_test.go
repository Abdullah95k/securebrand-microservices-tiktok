package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	dto "github.com/prometheus/client_model/go"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/store"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/dispatch"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// lightAccount is one read account with a post of comments comments.
func lightAccount(t *testing.T, e *env, id int, ref string, comments int, now time.Time) {
	t.Helper()
	e.exec(t, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status, profile_refreshed_at, page_read_at)
		VALUES ($1, 'SEC' || $1::bigint, $2, '\x01', 'active', $3, $3)`, id, ref, now)
	e.exec(t, `INSERT INTO account_usernames VALUES ($1, $2, now(), now())`, id, ref)
	e.exec(t, `INSERT INTO crawl_cursors (scope_type, scope_id, state) VALUES ('account_list', $1, 'complete')`, id)
	e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, last_success_at, origin, posts_per_day)
		VALUES ('u:' || $2::text, $1, 9900, $3, $3, $3, 'discovery', 1)`, id, ref, now)
	e.exec(t, `INSERT INTO posts (post_id, user_id, kind, created_at, status, content_hash, first_seen_at, last_seen_at, comment_count)
		VALUES ($1, $1, 'video', $2::timestamptz - interval '3 days', 'visible', '\x01', now(), now(), $3)`, id, now, comments)
}

func lightEnv(t *testing.T, now time.Time) *env {
	t.Helper()
	e := newEnv(t)
	e.cfg.Scheduler.Jitter = 0
	if _, err := ttstore.EnsurePartitions(context.Background(), e.db, now,
		store.PartitionWindow{MonthsBack: 1, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	return e
}

// Who is followed fully (owner D-232): the most commented, those asked for
// as HOT and the important ones; up at once with the last 30 days due, down
// after a week below the line, nobody back and forth at it.
func TestLevels(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	e := lightEnv(t, now)
	l := &Levels{DB: e.db, Cfg: e.cfg, Now: func() time.Time { return now }}
	for i := range 12 {
		lightAccount(t, e, 100+i, fmt.Sprintf("a%02d", i), 1000-i*10, now)
	}
	lightAccount(t, e, 120, "silent", 0, now)
	lightAccount(t, e, 121, "hot", 1, now)
	lightAccount(t, e, 122, "marked", 1, now)
	e.exec(t, `UPDATE account_schedule SET hot_requested_at = now() WHERE account_ref = 'u:hot'`)
	e.exec(t, `UPDATE account_schedule SET important = true WHERE account_ref = 'u:marked'`)
	e.exec(t, `UPDATE account_schedule SET posts_per_day = 0.1 WHERE account_ref IN ('u:silent', 'u:hot')`)
	// Found, never read: placed by what discovery saw of it.
	e.exec(t, `INSERT INTO account_schedule (account_ref, interval_seconds, next_run_at, origin) VALUES ('sec:BIG', 9900, $1, 'discovery'), ('sec:NEW', 9900, $1, 'discovery')`, now)
	e.exec(t, `INSERT INTO discovery_candidates (account_ref, state, schedule_ref, comments_per_day, first_seen_at, last_seen_at) VALUES ('sec:BIG', 'added', 'sec:BIG', 5000, now(), now())`)
	level := func(ref string) string {
		t.Helper()
		var v *string
		if err := e.db.QueryRow(ctx, `SELECT following FROM account_schedule WHERE account_ref = $1`, ref).Scan(&v); err != nil {
			t.Fatal(err)
		}
		if v == nil {
			return ""
		}
		return *v
	}
	tick := func() {
		t.Helper()
		if err := l.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	tick()
	if got := level("u:a00"); got != "" {
		t.Fatalf("mode off placed an account: %q", got)
	}
	e.cfg.TT.Light.Mode, e.cfg.TT.Light.FullTop = config.LightOn, 10
	tick()
	for ref, want := range map[string]string{"sec:BIG": "full", "sec:NEW": "light", "u:a00": "full", "u:a08": "full", "u:a09": "light",
		"u:silent": "light", "u:hot": "full", "u:marked": "full"} {
		if got := level(ref); got != want {
			t.Errorf("%s: %q, want %q", ref, got, want)
		}
	}
	var slow int
	if err := e.db.QueryRow(ctx, `SELECT count(*) FROM account_schedule WHERE slow_interval_seconds = 21600`).Scan(&slow); err != nil || slow != 1 {
		t.Errorf("%d accounts on the longer interval (%v), want the silent light one", slow, err)
	}
	// Just below the line (11th of 10, within the tenth): stays.
	e.exec(t, `UPDATE posts SET comment_count = 925 WHERE user_id = 109`) // passes a08's 920
	e.exec(t, `UPDATE account_schedule SET walks = '{"2592000": "2020-01-01T00:00:00Z"}' WHERE account_ref = 'u:a09'`)
	tick()
	if level("u:a09") != "full" || level("u:a08") != "full" {
		t.Errorf("a09 %q and a08 %q, want both full", level("u:a09"), level("u:a08"))
	}
	var raw []byte
	if err := e.db.QueryRow(ctx, `SELECT walks FROM account_schedule WHERE account_ref = 'u:a09'`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if w, ok := DueWalk(e.cfg.TT.Freshness.MetricsWalks, Walks(raw), now); !ok || w.Back != 720*time.Hour {
		t.Errorf("gone up, its next walk is %v (%v), want the last 30 days", w.Back, ok)
	}
	// Well below: full for a week, then light; a better day starts it over.
	e.exec(t, `UPDATE posts SET comment_count = 1 WHERE user_id = 100`)
	tick()
	now = now.Add(6 * 24 * time.Hour)
	tick()
	if got := level("u:a00"); got != "full" {
		t.Errorf("six days below the line: %q, want still full", got)
	}
	now = now.Add(25 * time.Hour)
	tick()
	if got := level("u:a00"); got != "light" {
		t.Errorf("a week below the line: %q, want light", got)
	}
	e.exec(t, `UPDATE account_schedule SET important = true WHERE account_ref = 'u:a00'`)
	tick()
	if got := level("u:a00"); got != "full" {
		t.Errorf("marked important: %q, want full at once", got)
	}
}

// A light account's jobs: no metrics walk but its own short daily one, with
// the checks; a first read of 30 days; the longer interval only where it is
// set. In record mode everything is as without it, and the job says so.
func TestPlannerLight(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	e := lightEnv(t, now)
	lightAccount(t, e, 200, "light", 5, now)
	lightAccount(t, e, 201, "slow", 0, now)
	lightAccount(t, e, 202, "full", 5, now)
	e.exec(t, `UPDATE account_schedule SET following = CASE account_ref WHEN 'u:full' THEN 'full' ELSE 'light' END,
		slow_interval_seconds = CASE account_ref WHEN 'u:slow' THEN 21600 END`)
	e.exec(t, `INSERT INTO account_schedule (account_ref, interval_seconds, next_run_at, admitted_at, origin) VALUES
		('sec:FOUND', 9900, $1, $1, 'discovery'), ('sec:OWNED', 9900, $1, $1, 'owner')`, now)
	p := &Planner{DB: e.db, Dispatch: e.disp, Cfg: e.cfg, Now: func() time.Time { return now }}
	type job struct {
		mode, following, walk string
		lane                  int16
		days                  float64
		next                  time.Duration
	}
	run := func() map[string]job {
		t.Helper()
		e.exec(t, `DELETE FROM jobs`)
		e.exec(t, `UPDATE account_schedule SET next_run_at = $1, last_job_id = NULL`, now)
		if err := p.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		rows, err := e.db.Query(ctx, `SELECT j.account_ref, j.mode, j.lane, j.params, s.next_run_at FROM jobs j JOIN account_schedule s USING (account_ref)`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[string]job{}
		for rows.Next() {
			var ref string
			var j job
			var raw []byte
			var next time.Time
			if err := rows.Scan(&ref, &j.mode, &j.lane, &raw, &next); err != nil {
				t.Fatal(err)
			}
			var ps struct {
				Walk   string
				Limits struct {
					MaxAgeSeconds float64 `json:"max_age_seconds"`
					Following     int     `json:"following"`
				}
			}
			if err := json.Unmarshal(raw, &ps); err != nil {
				t.Fatal(err)
			}
			j.walk, j.days, j.next = ps.Walk, ps.Limits.MaxAgeSeconds/86400, next.Sub(now)
			j.following = []string{"", "light", "record"}[ps.Limits.Following]
			out[ref] = j
		}
		return out
	}
	const normal, longer = 9900 * time.Second, 6 * time.Hour
	check := func(mode string, want map[string]job) {
		t.Helper()
		e.cfg.TT.Light.Mode = mode
		got := run()
		for ref, w := range want {
			if got[ref] != w {
				t.Errorf("mode %s, %s: %+v, want %+v", mode, ref, got[ref], w)
			}
		}
	}
	asNow := func(following string) map[string]job {
		return map[string]job{
			"u:light":   {dispatch.ModeRefresh, following, "31536000", 3, 365, normal},
			"u:slow":    {dispatch.ModeRefresh, following, "31536000", 3, 365, normal},
			"u:full":    {dispatch.ModeRefresh, "", "31536000", 3, 365, normal},
			"sec:FOUND": {dispatch.ModeFull, following, "", 3, 365, normal},
			"sec:OWNED": {dispatch.ModeFull, "", "", 3, 365, normal},
		}
	}
	check(config.LightOff, asNow(""))
	check(config.LightRecord, asNow("record"))
	on := asNow("")
	on["u:light"] = job{dispatch.ModeRefresh, "light", "691200", 2, 8, normal}
	on["u:slow"] = job{dispatch.ModeRefresh, "light", "691200", 2, 8, longer}
	on["sec:FOUND"] = job{dispatch.ModeFull, "light", "", 3, 30, normal}
	check(config.LightOn, on)

	// The walk done, the next is a plain check; it is due again in a day.
	f := &Finalizer{DB: e.db, Cfg: e.cfg, Now: func() time.Time { return now }}
	var raw []byte
	if err := e.db.QueryRow(ctx, `SELECT params FROM jobs WHERE account_ref = 'u:light'`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var id uuid.UUID
	if err := e.db.QueryRow(ctx, `SELECT last_job_id FROM account_schedule WHERE account_ref = 'u:light'`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if err := f.schedule(ctx, id, "completed", dispatch.ModeRefresh, raw, now, &dispatch.Account{UserID: 200, Status: "active"}, "", true); err != nil {
		t.Fatal(err)
	}
	if got := run()["u:light"]; got.mode != dispatch.ModeIncremental || got.following != "light" {
		t.Errorf("after the day's walk: %+v, want a light check", got)
	}
	now = now.Add(25 * time.Hour)
	if got := run()["u:light"]; got.walk != "691200" {
		t.Errorf("a day later: %+v, want the walk again", got)
	}

	// An account on the longer interval is not unchecked before its time.
	e.exec(t, `UPDATE account_schedule SET enabled = account_ref = 'u:slow', last_success_at = $1::timestamptz - interval '7 hours'`, now)
	if err := p.TierGauges(ctx); err != nil {
		t.Fatal(err)
	}
	var m dto.Metric
	if err := metrics.CheckOldest.Write(&m); err != nil {
		t.Fatal(err)
	}
	if got := m.GetGauge().GetValue(); got < 3.5*3600 || got > 4*3600 {
		t.Errorf("oldest check %v s, want the 7 hours less the extra 3 h 15 min", got)
	}
}

// How a list job's account is followed, for its coverage: 0 in full, 1
// lightly (in record mode, how it would be); nothing where it isn't known.
func TestFollowedLightly(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, following, hot, important, origin, enabled) VALUES
		('u:light', 1, 9900, now(), 'light', false, false, 'owner', true), ('u:full', 2, 9900, now(), 'full', false, false, 'discovery', true),
		('u:hot', 3, 9900, now(), 'light', true, false, 'discovery', true), ('sec:new', NULL, 9900, now(), NULL, false, false, 'discovery', true),
		('sec:newmark', NULL, 9900, now(), NULL, false, true, 'discovery', true), ('u:off', 4, 9900, now(), 'light', false, false, 'owner', false)`)
	e.cfg.TT.Hot.Enabled = true
	one := int64(1)
	for _, tc := range []struct {
		mode, kind, ref string
		user            *int64
		want            string
	}{
		{config.LightOn, dispatch.KindScheduled, "u:light", nil, "1"},
		{config.LightRecord, dispatch.KindScheduled, "u:light", nil, "1"},
		{config.LightOff, dispatch.KindScheduled, "u:light", nil, "0"},
		{config.LightOn, dispatch.KindOnDemand, "u:renamed", &one, "1"},
		{config.LightOn, dispatch.KindBackfill, "u:full", nil, "0"},
		{config.LightOn, dispatch.KindScheduled, "u:hot", nil, "0"},
		{config.LightOn, dispatch.KindBackfill, "sec:new", nil, "1"},
		{config.LightOn, dispatch.KindBackfill, "sec:newmark", nil, "0"},
		{config.LightOn, dispatch.KindOnDemand, "u:nobody", nil, "-"},
		{config.LightOn, dispatch.KindOnDemand, "u:off", nil, "-"},
		{config.LightOn, dispatch.KindEntry, "u:light", nil, "-"},
		{config.LightOn, dispatch.KindFollows, "u:light", nil, "-"},
	} {
		e.cfg.TT.Light.Mode = tc.mode
		got := "-"
		if n := followedLightly(ctx, e.db, e.cfg, tc.kind, tc.ref, tc.user); n != nil {
			got = fmt.Sprint(*n)
		}
		if got != tc.want {
			t.Errorf("mode %s, %s of %s: %s, want %s", tc.mode, tc.kind, tc.ref, got, tc.want)
		}
	}
}
