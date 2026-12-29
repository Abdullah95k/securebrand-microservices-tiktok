package stage

import (
	"context"
	"errors"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices-tiktok/configs"
	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/proxy"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/session"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/transport"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/tttest"
)

// A check whose profile refresh is due takes an identity on an exit that can
// load a page, not the one released last, whose exit just loaded one. With
// no exit free it goes on at once with any identity, and so does a check
// with nothing due, or a continuation (the profile is read at the start).
func TestDueRefreshTakesAnExitThatCanLoad(t *testing.T) {
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	proxies, err := proxy.New(config.Proxy{
		Tiers: []config.ProxyTier{{Name: "isp", Kind: "static_list",
			Endpoints: []string{"http://203.0.113.10:8000", "http://198.51.100.10:8000"}}},
		Routing:   map[string][]string{"default": {"isp"}},
		PageLoads: config.PageLoads{Interval: time.Hour, Backoff: time.Hour, MaxBackoff: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, err := session.LoadFingerprints(fpBytes)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := session.NewPool(session.PoolConfig{BaseURL: "https://www.tiktok.com", Profile: "chrome_152", IdentityRPS: 1, IdentityBurst: 1,
		MaxPerTier: 4, PacedWait: 5 * time.Second}, proxies, fps,
		func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	s := &AccountStage{D: &Deps{Cfg: cfg, Pool: pool, Proxies: proxies}}
	ctx := context.Background()
	fresh := timestamppb.Now()
	seen := &tkstaskv1.AccountScope{AccountSeenAt: fresh, PageSeenAt: fresh}
	due := &tkstaskv1.AccountScope{AccountSeenAt: fresh, PageSeenAt: timestamppb.New(time.Now().Add(-10 * 365 * 24 * time.Hour))}
	get := func(tk *tkstaskv1.Task, sc *tkstaskv1.AccountScope) *session.Identity {
		t.Helper()
		start := time.Now()
		id, err := s.listIdentity(ctx, tk, s.refreshDue(ctx, tk, sc, map[string]int64{}))
		if err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d > time.Second {
			t.Fatalf("waited %s", d)
		}
		id.TakeReservation() // it loads its page
		pool.Release(id)
		return id
	}
	a := get(&tkstaskv1.Task{}, seen)
	if got := get(&tkstaskv1.Task{}, seen); got != a {
		t.Fatal("nothing due: want the identity released last")
	}
	if got := get(&tkstaskv1.Task{Seq: 1}, due); got != a {
		t.Fatal("a continuation: want the identity released last")
	}
	b := get(&tkstaskv1.Task{}, due)
	if b == a || b.Endpoint.Exit == a.Endpoint.Exit {
		t.Fatal("refresh due: want an identity on the exit that can load a page")
	}
	if got := get(&tkstaskv1.Task{}, due); got != b {
		t.Fatal("no exit can load a page: want any identity, at once")
	}
}

// A list page without posts counts as hiding them only when a visible post
// is stored for the days it covers.
func TestEmptyPageKnowsStoredPosts(t *testing.T) {
	h := newHarness(t, tttest.Options{})
	acc := h.env.World.Accounts()[0]
	h.check("backfill", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	store(t, h, "backfill")
	s := &AccountStage{D: h.d}
	ctx := context.Background()
	var newest time.Time
	if err := h.d.DB.QueryRow(ctx, `SELECT max(created_at) FROM posts WHERE user_id = $1`, acc.UID).Scan(&newest); err != nil {
		t.Fatal(err)
	}
	count := func(stored string) float64 {
		var m dto.Metric
		if err := metrics.ListEmpties.WithLabelValues(stored).Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetCounter().GetValue()
	}
	for _, tc := range []struct {
		name, want string
		cursor     time.Time
	}{
		{"a post the day before", "posts", newest.Add(day)},
		{"nothing for a week", "none", newest.Add(8 * day)},
	} {
		before := count(tc.want)
		s.emptyPage(ctx, acc.UID, tc.cursor.UnixMilli())
		if got := count(tc.want) - before; got != 1 {
			t.Errorf("%s: %s counted %v times", tc.name, tc.want, got)
		}
	}
	if _, err := h.d.DB.Exec(ctx, `UPDATE posts SET status = 'unavailable' WHERE user_id = $1`, acc.UID); err != nil {
		t.Fatal(err)
	}
	before := count("none")
	s.emptyPage(ctx, acc.UID, newest.Add(day).UnixMilli())
	if count("none")-before != 1 {
		t.Error("posts no longer public count as hidden")
	}
}

// With more refreshes due than the exits carry, the accounts read longest
// ago go first; one never read, or asked for on demand, does not wait.
func TestOldestRefreshGoesFirst(t *testing.T) {
	h := newHarness(t, tttest.Options{})
	ctx := context.Background()
	h.d.Cfg.TT.Freshness.RefreshPerHour = 1 // two until the next check (2 h 45 min)
	now := h.d.now()
	ago := func(hours int) *timestamppb.Timestamp {
		return timestamppb.New(now.Add(-time.Duration(hours) * time.Hour))
	}
	for i, hours := range []int{70, 60, 50, 40} {
		uid := int64(9000 + i)
		if _, err := h.d.DB.Exec(ctx, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status, profile_refreshed_at)
			VALUES ($1, 'S' || $1::bigint, 'u' || $1::bigint, '\x01', 'active', $2)`, uid, ago(hours).AsTime()); err != nil {
			t.Fatal(err)
		}
		if _, err := h.d.DB.Exec(ctx, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at)
			VALUES ('id:' || $1::bigint, $1, 9900, now(), now())`, uid); err != nil {
			t.Fatal(err)
		}
	}
	s := &AccountStage{D: h.d}
	p1, p0 := &tkstaskv1.Task{Lane: tkstaskv1.Lane_LANE_P1}, &tkstaskv1.Task{Lane: tkstaskv1.Lane_LANE_P0}
	for _, tc := range []struct {
		name string
		tk   *tkstaskv1.Task
		seen *timestamppb.Timestamp
		want bool
	}{
		{"the oldest", p1, ago(70), true},
		{"the second", p1, ago(60), true},
		{"the third", p1, ago(50), false},
		{"on demand", p0, ago(50), true},
		{"never read", p1, nil, true},
		{"not due", p1, ago(1), false},
	} {
		c := map[string]int64{}
		if got := s.refreshDue(ctx, tc.tk, &tkstaskv1.AccountScope{AccountSeenAt: tc.seen, PageSeenAt: tc.seen}, c); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
		if waits := c["refresh_waits"] == 1; waits != (tc.name == "the third") {
			t.Errorf("%s: counters %v", tc.name, c)
		}
	}
	h.d.Cfg.TT.Freshness.RefreshPerHour = 0
	if !s.refreshDue(ctx, p1, &tkstaskv1.AccountScope{AccountSeenAt: ago(50), PageSeenAt: ago(50)}, map[string]int64{}) {
		t.Error("no order set: every due check refreshes")
	}
}

// A missing post's page is read on another exit while the walk's own paces
// its page loads; with none free it is put off.
func TestMissingPostUsesAnotherExit(t *testing.T) {
	env := tttest.New(t, tttest.Options{})
	proxies, err := proxy.New(config.Proxy{
		Tiers: []config.ProxyTier{{Name: "isp", Kind: "static_list",
			Endpoints: []string{"http://203.0.113.10:8000", "http://198.51.100.10:8000"}}},
		Routing:   map[string][]string{"default": {"isp"}},
		PageLoads: config.PageLoads{Interval: time.Hour, Backoff: time.Hour, MaxBackoff: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, err := session.LoadFingerprints(fpBytes)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := session.NewPool(session.PoolConfig{BaseURL: env.HTTP.URL, Profile: "chrome_152", IdentityRPS: 100, IdentityBurst: 10,
		MaxRequestsMin: 1000, MaxRequestsMax: 1001, MaxPerTier: 4, PacedWait: 5 * time.Second}, proxies, fps,
		func(transport.Options) (transport.Doer, error) { return transport.NewStd(5 * time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	loader := *env.Loader
	loader.Gate = proxies
	s := &AccountStage{D: &Deps{Pool: pool, Proxies: proxies, Loader: &loader}}
	ctx := context.Background()
	acc := env.World.Accounts()[0]
	id, err := pool.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []error{nil, nil, session.ErrPaced} {
		pl, region, err := s.loadPost(ctx, &tkstaskv1.Task{}, id, postURL(id, acc.Username, acc.Posts[i].ID, false))
		if !errors.Is(err, want) || (want == nil && (pl == nil || region == "")) {
			t.Fatalf("page %d: %v %q %v, want %v", i, pl != nil, region, err, want)
		}
	}
}
