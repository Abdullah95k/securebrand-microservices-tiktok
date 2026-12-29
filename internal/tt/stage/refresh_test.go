package stage

import (
	"context"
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
		id, err := s.listIdentity(ctx, tk, sc)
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
