package scheduler

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	dto "github.com/prometheus/client_model/go"

	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/store"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/dispatch"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// A HOT account's checks come every tt.hot.interval, the others' and, with
// tt.hot off, its own every interval_seconds (owner D-088).
func TestPlannerHotInterval(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	e.cfg.Scheduler.Jitter = 0
	p := &Planner{DB: e.db, Dispatch: e.disp, Cfg: e.cfg, Now: func() time.Time { return now }}
	e.exec(t, `INSERT INTO account_schedule (account_ref, interval_seconds, next_run_at, admitted_at, hot, tier) VALUES
		('u:hot', 9900, $1, $1, true, 'T3'), ('u:short', 1800, $1, $1, true, 'T3'), ('u:rest', 9900, $1, $1, false, 'T0')`, now)
	next := func(ref string) time.Duration {
		t.Helper()
		var at time.Time
		if err := e.db.QueryRow(ctx, `SELECT next_run_at FROM account_schedule WHERE account_ref = $1`, ref).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at.Sub(now)
	}
	for _, on := range []bool{true, false} {
		e.cfg.TT.Hot.Enabled = on
		e.exec(t, `DELETE FROM jobs`)
		e.exec(t, `UPDATE account_schedule SET next_run_at = $1, last_job_id = NULL`, now)
		if on {
			// More due than a tick takes: HOT first, whatever the tier.
			e.cfg.Scheduler.PlannerBatch = 2
			if err := p.Tick(ctx); err != nil {
				t.Fatal(err)
			}
			if next("u:rest") != 0 {
				t.Error("a T0 account went before a HOT one")
			}
			e.cfg.Scheduler.PlannerBatch = 100
		}
		if err := p.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		want := map[string]time.Duration{"u:hot": 45 * time.Minute, "u:short": 30 * time.Minute, "u:rest": 9900 * time.Second}
		if !on {
			want["u:hot"] = 9900 * time.Second
		}
		for ref, w := range want {
			if got := next(ref); got != w {
				t.Errorf("tt.hot %v: %s next in %v, want %v", on, ref, got, w)
			}
		}
	}
}

// A metrics walk takes a check's slot from the backfill lane. A HOT
// account's check does not wait for it: it runs beside the walk at the next
// tick. The walk still counts when it ends, though it is no longer the
// account's last job, so it is not due again.
func TestHotCheckBesideWalk(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	e.cfg.TT.Hot.Enabled = true
	e.exec(t, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status, profile_refreshed_at, page_read_at)
		VALUES (70, 'SEC70', 'hot', '\x01', 'active', now(), now())`)
	e.exec(t, `INSERT INTO account_usernames VALUES (70, 'hot', now(), now())`)
	e.exec(t, `INSERT INTO crawl_cursors (scope_type, scope_id, state) VALUES ('account_list', 70, 'complete')`)
	e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, hot)
		VALUES ('u:hot', 70, 9900, $1, $1, true)`, now)
	p := &Planner{DB: e.db, Dispatch: e.disp, Cfg: e.cfg, Now: func() time.Time { return now }}
	last := func() (id uuid.UUID, mode string, params []byte) {
		t.Helper()
		if err := p.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		if err := e.db.QueryRow(ctx, `SELECT j.job_id, j.mode, j.params FROM account_schedule s JOIN jobs j ON j.job_id = s.last_job_id`).
			Scan(&id, &mode, &params); err != nil {
			t.Fatal(err)
		}
		return id, mode, params
	}
	walk, mode, params := last()
	if mode != dispatch.ModeRefresh {
		t.Fatalf("first job %s, want the due walk", mode)
	}
	if _, mode, _ = last(); mode != dispatch.ModeIncremental {
		t.Fatalf("next tick's job %s, want the check beside the walk", mode)
	}
	f := &Finalizer{DB: e.db, Cfg: e.cfg, Now: func() time.Time { return now.Add(time.Hour) }}
	if err := f.schedule(ctx, walk, "completed", dispatch.ModeRefresh, params, now, &dispatch.Account{UserID: 70, Status: "active"}, "", true); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err := e.db.QueryRow(ctx, `SELECT walks FROM account_schedule`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if w, due := DueWalk(e.cfg.TT.Freshness.MetricsWalks, Walks(raw), now.Add(2*time.Hour)); due {
		t.Errorf("the finished walk is due again (%v back)", w.Back)
	}
}

// A check overtaken by the next one (its comment reads outlast the
// interval) still counts as the account's last success, or an account whose
// checks always overlap would look unchecked for good
// (TksAccountUncheckedLong, 2026-12-25). A failed or cancelled one does not.
func TestOvertakenCheckCounts(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	at := time.Now().UTC().Truncate(time.Second).Add(-8 * time.Hour)
	older, newer := uuid.New(), uuid.New()
	e.exec(t, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status) VALUES (71, 'SEC71', 'busy', '\x01', 'active')`)
	for _, id := range []uuid.UUID{older, newer} {
		e.exec(t, `INSERT INTO jobs (job_id, kind, lane, mode, account_ref, user_id, params, status, created_at, dispatched_at)
			VALUES ($1, 'scheduled', 2, 'incremental', 'u:busy', 71, '{}', 'running', now(), now())`, id)
	}
	e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, last_success_at, last_job_id)
		VALUES ('u:busy', 71, 9900, now(), now(), $1, $2)`, at, newer)
	f := &Finalizer{DB: e.db, Cfg: e.cfg}
	acc := &dispatch.Account{UserID: 71, Status: "active"}
	for _, c := range []struct {
		final   string
		created time.Time
		want    time.Time
	}{
		{"failed", at.Add(time.Hour), at},
		{"cancelled", at.Add(time.Hour), at},
		{"completed", at.Add(5 * time.Hour), at.Add(5 * time.Hour)},
		{"completed", at.Add(2 * time.Hour), at.Add(5 * time.Hour)}, // never back
	} {
		if err := f.schedule(ctx, older, c.final, dispatch.ModeIncremental, nil, c.created, acc, "", true); err != nil {
			t.Fatal(err)
		}
		var got time.Time
		if err := e.db.QueryRow(ctx, `SELECT last_success_at FROM account_schedule`).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if !got.Equal(c.want) {
			t.Errorf("after a %s check overtaken by the next: last success %v, want %v", c.final, got.UTC(), c.want)
		}
	}
}

// A backfill waiting in its queue for days is not closed: closing it drops
// its posts' unread comments. A check as old is, and so is a backfill past
// its own limit, or one of any age with nothing left in the queue.
func TestReaperLeavesQueuedBackfills(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	ids := map[string]uuid.UUID{}
	for _, j := range []struct {
		name string
		lane int16
		age  time.Duration
	}{{"backfill of 2 days", int16(tkstaskv1.Lane_LANE_P2), 48 * time.Hour}, {"backfill of 7 days", int16(tkstaskv1.Lane_LANE_P2), 168 * time.Hour}, {"check of 2 days", int16(tkstaskv1.Lane_LANE_P1), 48 * time.Hour}} {
		id := uuid.New()
		ids[j.name] = id
		e.exec(t, `INSERT INTO jobs (job_id, kind, lane, mode, account_ref, params, status, created_at, dispatched_at)
			VALUES ($1, 'scheduled', $2, 'full', 'u:x', '{}', 'running', now() - $3::interval, now())`, id, j.lane, j.age.String())
		if err := e.trk.Spawn(ctx, id.String(), "t1"); err != nil {
			t.Fatal(err)
		}
	}
	waiting := map[int16]int64{int16(tkstaskv1.Lane_LANE_P1): 5, int16(tkstaskv1.Lane_LANE_P2): 5}
	r := &Reaper{DB: e.db, Jobs: e.trk, Producer: e.prod, After: time.Millisecond, MaxAge: 24 * time.Hour, MaxAgeBackfill: 144 * time.Hour,
		Backlog: func(context.Context) (map[int16]int64, error) { return waiting, nil }}
	time.Sleep(1100 * time.Millisecond) // activity is kept in seconds
	check := func(when string, want map[string]string) {
		t.Helper()
		if err := r.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		for name, w := range want {
			var got string
			if err := e.db.QueryRow(ctx, `SELECT status FROM jobs WHERE job_id = $1`, ids[name]).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != w {
				t.Errorf("%s: %s is %s, want %s", when, name, got, w)
			}
		}
	}
	check("tasks waiting", map[string]string{"backfill of 2 days": "running", "backfill of 7 days": "partial", "check of 2 days": "partial"})
	waiting = nil
	check("queue empty", map[string]string{"backfill of 2 days": "partial"})
}

// Only a job that read a post list to its end stands for a metrics walk,
// and a backfill cancelled on its way makes the walks due again: they bring
// the comments it left (2026-12-25). The one-off migration 00030
// does the same for accounts with unread posts, and leaves others alone.
func TestWalksOnlyWhenRead(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	job := uuid.New()
	e.exec(t, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status) VALUES (72, 'SEC72', 'walked', '\x01', 'active')`)
	e.exec(t, `INSERT INTO jobs (job_id, kind, lane, mode, account_ref, user_id, params, status, created_at, dispatched_at)
		VALUES ($1, 'backfill', 3, 'full', 'u:walked', 72, '{}', 'running', now(), now())`, job)
	e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, last_job_id)
		VALUES ('u:walked', 72, 9900, now(), now(), $1)`, job)
	f := &Finalizer{DB: e.db, Cfg: e.cfg}
	due := func() bool {
		t.Helper()
		var raw []byte
		if err := e.db.QueryRow(ctx, `SELECT walks FROM account_schedule`).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		w, ok := DueWalk(e.cfg.TT.Freshness.MetricsWalks, Walks(raw), time.Now())
		return ok && w.Back == 365*24*time.Hour
	}
	for _, c := range []struct {
		name, final string
		counters    map[string]int64
		due         bool
	}{
		{"failed first read", "partial", map[string]int64{"tasks_failed": 1}, true},
		{"finished backfill", "completed", map[string]int64{"lists_age": 1}, false},
		{"cancelled backfill", "cancelled", map[string]int64{"lists_age": 1}, true},
	} {
		if err := f.schedule(ctx, job, c.final, dispatch.ModeFull, nil, time.Now(), &dispatch.Account{UserID: 72, Status: "active"},
			"", listRead(c.counters)); err != nil {
			t.Fatal(err)
		}
		if got := due(); got != c.due {
			t.Errorf("after a %s the year's walk is due: %v, want %v", c.name, got, c.due)
		}
	}

	raw, err := os.ReadFile("../../../migrations/tt/00030_walk_again.sql")
	if err != nil {
		t.Fatal(err)
	}
	sql, _, _ := strings.Cut(string(raw), "-- +goose Down")
	if _, err := ttstore.EnsurePartitions(ctx, e.db, time.Now().UTC(),
		store.PartitionWindow{MonthsBack: 1, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	e.exec(t, `UPDATE account_schedule SET walks = jsonb_build_object('31536000', now(), '2592000', now())`)
	for _, c := range []struct {
		state string
		want  int64
	}{{"complete", 0}, {"partial", 1}, {"partial", 0}} { // the last: run again
		if c.want == 0 && c.state == "complete" {
			e.exec(t, `INSERT INTO posts (post_id, user_id, kind, created_at, status, comment_count, comments_state, content_hash, first_seen_at, last_seen_at)
				VALUES (1, 72, 'video', date_trunc('month', now()), 'visible', 5, 'complete', '\x01', now(), now())`)
		}
		e.exec(t, `UPDATE posts SET comments_state = $1`, c.state)
		tag, err := e.db.Exec(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		if n := tag.RowsAffected(); n != c.want {
			t.Errorf("migration 00030 with a %s post: %d accounts, want %d", c.state, n, c.want)
		}
	}
	if !due() {
		t.Error("migration 00030 did not make the year's walk due")
	}
}

// A check that succeeds after failures brings the account back to its own
// interval; one that fails, or succeeds as usual, leaves the next check
// where the planner put it.
func TestSuccessEndsBackoff(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	job := uuid.New()
	e.exec(t, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status) VALUES (76, 'SEC76', 'backed', '\x01', 'active')`)
	e.exec(t, `INSERT INTO jobs (job_id, kind, lane, mode, account_ref, user_id, params, status, created_at, dispatched_at)
		VALUES ($1, 'scheduled', 2, 'incremental', 'u:backed', 76, '{}', 'running', now(), now())`, job)
	e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, last_job_id)
		VALUES ('u:backed', 76, 9900, now(), now(), $1)`, job)
	f := &Finalizer{DB: e.db, Cfg: e.cfg}
	for _, c := range []struct {
		name, final string
		failures    int
		hours       float64
	}{{"success after failures", "completed", 3, 2.75}, {"another failure", "failed", 3, 22}, {"usual success", "completed", 0, 22}} {
		e.exec(t, `UPDATE account_schedule SET consecutive_failures = $1, next_run_at = now() + interval '22 hours'`, c.failures)
		if err := f.schedule(ctx, job, c.final, dispatch.ModeIncremental, nil, time.Now(), &dispatch.Account{UserID: 76, Status: "active"}, "", true); err != nil {
			t.Fatal(err)
		}
		var hours float64
		if err := e.db.QueryRow(ctx, `SELECT extract(epoch FROM next_run_at - now()) / 3600 FROM account_schedule`).Scan(&hours); err != nil {
			t.Fatal(err)
		}
		if hours < c.hours-0.1 || hours > c.hours+0.1 {
			t.Errorf("%s: next check in %.2f h, want %.2f", c.name, hours, c.hours)
		}
	}
}

// The oldest check counts from an account's admission: accounts waiting for
// it have no check to miss, and must not hide one that has.
func TestOldestCheckLeavesOutWaiting(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	p := &Planner{DB: e.db, Cfg: e.cfg, Now: time.Now}
	oldest := func() float64 {
		t.Helper()
		if err := p.TierGauges(ctx); err != nil {
			t.Fatal(err)
		}
		var m dto.Metric
		if err := metrics.CheckOldest.Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetGauge().GetValue() / 3600
	}
	e.exec(t, `INSERT INTO account_schedule (account_ref, interval_seconds, next_run_at, admitted_at, created_at) VALUES
		('u:waiting', 9900, now(), NULL, now() - interval '30 hours'),
		('u:fresh', 9900, now(), now() - interval '1 hour', now() - interval '30 hours')`)
	if h := oldest(); h < 0.9 || h > 1.1 {
		t.Errorf("oldest %.1f h with one account waiting and one admitted an hour ago, want 1", h)
	}
	e.exec(t, `UPDATE account_schedule SET last_success_at = now() - interval '8 hours' WHERE account_ref = 'u:fresh'`)
	if h := oldest(); h < 7.9 || h > 8.1 {
		t.Errorf("oldest %.1f h, want the 8 of the admitted account", h)
	}
}
