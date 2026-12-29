// Package e2e runs tks's pipeline in-process against fakett, with real
// Postgres (schema tt), Kafka (Redpanda) and Valkey: the crawler and the
// persister as internal/tt/app wires them for cmd/tks-crawler and
// cmd/tks-persister. Its tests compare what the store holds with fakett's
// ground truth (docs/tiktok build brief §8, A6).
package e2e

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/minio/minio-go/v7"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"

	"github.com/abdullah95k/securebrand-microservices-tiktok/configs"
	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/fakett"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/run"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/s3x"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/proxy"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/registry"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/session"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/transport"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/store"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/app"
	ttclient "github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/client"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
	ttpersist "github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/persist"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/sign"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/topics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// Stack is a running pipeline.
type Stack struct {
	Cfg      *config.Config
	DB       *pgxpool.Pool
	Redis    *redis.Client
	Producer *kafka.Producer
	World    *fakett.World
	Fake     *fakett.Server
	Crawler  *app.Crawler
	Signer   *Signer
	// SignerDown makes tks-signer unreachable (with Options.RemoteSigner):
	// every connection to it is dropped.
	SignerDown atomic.Bool
	// SignerDropped counts the calls to be signed that it dropped while down
	// (not the outcome reports: a post list's comes before any comment call).
	SignerDropped atomic.Int64
	Tracker       *jobs.Tracker
	// Requests counts the HTTP requests fakett answered.
	Requests atomic.Int64

	mu     sync.Mutex
	groups map[string]*group
	copts  app.CrawlerOptions
}

// group is a set of components started and stopped together, so a test can
// restart one part of the pipeline.
type group struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// Options tweak the stack.
type Options struct {
	Spec   fakett.Spec
	Faults fakett.Faults
	Config func(*config.Config)
	// CrawlerDrain overrides how long a stopping crawler lets in-flight
	// tasks run before abandoning them (a short one is a crash).
	CrawlerDrain time.Duration
	// Latency delays every fakett answer, as a proxy's round trip does.
	Latency time.Duration
	// RemoteSigner runs the crawler with tt.signer.mode remote: Signer
	// behind tks-signer's handler (internal/tt/sign.Server), which the
	// crawler reaches over HTTP, as the chart deploys it (M9d).
	RemoteSigner bool
}

// Signer stands in for the browser signer's pages (internal/tt/sign has its
// own tests with Chromium): it adds the parameter fakett checks, as
// TikTok's script adds its signature, and counts what it signed. With
// Refuse set it leaves URLs unsigned, as a signer whose pages TikTok
// stopped honouring, so fakett refuses the calls.
type Signer struct {
	Calls  atomic.Int64
	Refuse atomic.Bool
}

func (s *Signer) SignURL(_ context.Context, _ *session.Identity, _, raw, _ string) (string, error) {
	s.Calls.Add(1)
	if s.Refuse.Load() {
		return raw, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("X-Gnarly", "e2e-signature")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// Start brings up the stack; it stops at test cleanup. fakett answers the
// comment and reply calls only when signed, as TikTok does (C2, C3).
func Start(t *testing.T, o Options) *Stack {
	t.Helper()
	if os.Getenv("TKS_E2E_DEBUG") != "" {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}
	ctx := context.Background()
	brokers := testenv.Kafka(t)
	rdb := testenv.Redis(t)
	dsn := testenv.EmptyPostgres(t)
	owner, err := ttstore.Open(ctx, dsn, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(owner.Close)
	if err := ttstore.MigrateUp(ctx, owner); err != nil {
		t.Fatal(err)
	}
	// Every component runs as a role that owns nothing, with the rights
	// tksctl migrate up grants in production (M18): what the pipeline
	// needs beyond them fails here.
	role, roleDSN := testenv.Role(t, owner, dsn)
	if _, err := ttstore.Grant(ctx, owner, config.PostgresRoles{Persister: role}); err != nil {
		t.Fatal(err)
	}
	db, err := ttstore.Open(ctx, roleDSN, 16)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)

	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	prefix := testenv.TopicPrefix()
	cfg.Kafka.Brokers, cfg.Kafka.TopicPrefix, cfg.Kafka.ProduceLinger = brokers, prefix, time.Millisecond
	cfg.Privacy.AuthorHMACKey = "tks-e2e-secret"
	cfg.TT.IdentityRPS, cfg.TT.IdentityBurst = 500, 20
	cfg.TT.AccountRPS, cfg.TT.AccountRPSP0, cfg.TT.GlobalRPS = 2000, 2000, 5000
	cfg.TT.RequestTimeout = 10 * time.Second
	cfg.TT.AIMD.Enabled = false
	// No jitter on the next check: the tests advance the world by exactly
	// an interval and expect the account due. With 10% jitter a check
	// could land up to 18 minutes later, after the tick (TestDiscoveryPartB
	// failed so, now and then).
	cfg.Scheduler.Jitter = 0
	cfg.TT.CaptureRaw = "none"
	// The shared contract's events, checked as production checks them; the
	// content.* topics are made below, as the platform makes them.
	cfg.TT.Content.Enabled, cfg.TT.Content.Production = true, true
	cfg.TT.Signer.Mode = config.SignerBrowser
	cfg.TT.CommentsPageSize = 10 // continuations within a post's comments
	cfg.Crawler.YieldPages = 2   // and within a list
	cfg.Crawler.Slots, cfg.Crawler.LaneMin = 24, 2
	cfg.Crawler.Lanes = map[string]int{"p0": 24, "p1": 16, "p2": 8}
	if o.Config != nil {
		o.Config(cfg)
	}

	spec := o.Spec
	if spec.Accounts == 0 {
		spec = fakett.DefaultSpec()
	}
	faults := o.Faults
	faults.RequireSignature = true
	faults.SignedPaths = []string{"/api/comment/list/", "/api/comment/list/reply/"}
	w := fakett.NewWorld(spec)
	fake := fakett.NewServer(w, fakett.Options{Faults: faults})
	s := &Stack{Cfg: cfg, Redis: rdb, World: w, Fake: fake, Signer: &Signer{}, Tracker: jobs.New(rdb), groups: map[string]*group{}}
	hs := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		s.Requests.Add(1)
		if o.Latency > 0 {
			time.Sleep(o.Latency)
		}
		fake.ServeHTTP(rw, r)
	}))
	t.Cleanup(hs.Close)
	cfg.TT.BaseURL = hs.URL

	// Schema, registry, partitions, topics.
	seed, err := ttclient.Seed()
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.ApplySeedTo(ctx, db, ttstore.Registry, seed); err != nil {
		t.Fatal(err)
	}
	if _, err := ttstore.EnsurePartitions(ctx, db, time.Now(),
		store.PartitionWindow{MonthsBack: 14, MonthsAhead: 1, DaysBack: 1, DaysAhead: 3}); err != nil {
		t.Fatal(err)
	}
	producer, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, ClientID: "e2e", TopicPrefix: prefix, Linger: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	tb, _ := configs.FS.ReadFile("tt/topics.yaml")
	var doc struct {
		Topics []kafka.TopicSpec `yaml:"topics"`
	}
	if err := yaml.Unmarshal(tb, &doc); err != nil {
		t.Fatal(err)
	}
	for i := range doc.Topics {
		doc.Topics[i].Partitions = min(doc.Topics[i].Partitions, 3)
	}
	for _, tp := range content.AllTopics {
		doc.Topics = append(doc.Topics, kafka.TopicSpec{Name: tp, Partitions: 3, Retention: 168 * time.Hour})
	}
	if err := kafka.EnsureTopics(ctx, producer.Client(), prefix, doc.Topics, 1); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		names := make([]string, len(doc.Topics))
		for i, tp := range doc.Topics {
			names[i] = prefix + tp.Name
		}
		cctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, _ = kadm.NewClient(producer.Client()).DeleteTopics(cctx, names...)
	})

	s.DB, s.Producer = db, producer
	s.copts = app.CrawlerOptions{Signer: s.Signer, DrainTimeout: o.CrawlerDrain,
		DoerFactory: func(transport.Options) (transport.Doer, error) { return transport.NewStd(10 * time.Second), nil }}
	if o.RemoteSigner {
		s.copts.Signer = nil // the crawler builds its tks-signer client from the configuration
		proxies, err := proxy.New(cfg.TT.Proxy)
		if err != nil {
			t.Fatal(err)
		}
		base, _ := url.Parse(hs.URL)
		h := (&sign.Server{Signer: s.Signer, Proxies: proxies, Base: base}).Handler()
		ss := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if s.SignerDown.Load() {
				if r.URL.Path == sign.SignPath {
					s.SignerDropped.Add(1)
				}
				if c, _, err := http.NewResponseController(rw).Hijack(); err == nil {
					_ = c.Close()
				}
				return
			}
			h.ServeHTTP(rw, r)
		}))
		t.Cleanup(ss.Close)
		cfg.TT.Signer.Mode, cfg.TT.Signer.RemoteURL = config.SignerRemote, ss.URL
	}
	t.Cleanup(s.Stop)
	s.RestartCrawler(t)
	s.RestartPersister(t)
	return s
}

func (s *Stack) start(name string, comps ...run.Func) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	g := &group{cancel: cancel, done: make(chan struct{})}
	s.groups[name] = g
	go func() {
		defer close(g.done)
		if err := run.Group(ctx, comps...); err != nil && ctx.Err() == nil {
			slog.Error("e2e: component group failed", "group", name, "err", err)
		}
	}()
}

func (s *Stack) stop(name string) {
	s.mu.Lock()
	g := s.groups[name]
	delete(s.groups, name)
	s.mu.Unlock()
	if g != nil {
		g.cancel()
		<-g.done
	}
}

// RestartCrawler stops the crawler (in-flight tasks get Options.CrawlerDrain
// to finish) and starts a new one, as a pod replacement would. Its clock
// follows fakett's world, so a test can move time forward.
func (s *Stack) RestartCrawler(t *testing.T) {
	t.Helper()
	s.stop("crawler")
	c, err := app.NewCrawler(context.Background(), s.Cfg, s.DB, s.Redis, s.Producer, s.copts)
	if err != nil {
		t.Fatal(err)
	}
	c.Deps.Now, c.Deps.Emit.Now = s.World.Clock, s.World.Clock
	s.mu.Lock()
	s.Crawler = c
	s.mu.Unlock()
	s.start("crawler", c.Components...)
}

// RestartPersister replaces the persister.
func (s *Stack) RestartPersister(t *testing.T) {
	t.Helper()
	s.stop("persister")
	pc, err := app.NewPersister(s.Cfg, s.DB, 100*time.Millisecond, s.World.Clock)
	if err != nil {
		t.Fatal(err)
	}
	s.start("persister", pc.Run)
}

// StartMedia starts tks-media-downloader as app.NewMedia wires it, on an
// in-memory S3 (whose client it returns) and with the world's clock, so a
// link's expiry follows fakett's. It stops at test cleanup.
func (s *Stack) StartMedia(t *testing.T) *minio.Client {
	t.Helper()
	ctx := context.Background()
	srv := httptest.NewServer(gofakes3.New(s3mem.New()).Server())
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	s3, err := s3x.Open(ctx, u.Host, "k", "secretsecret", "us-east-1", false, s.Cfg.S3.MediaBucket)
	if err != nil {
		t.Fatal(err)
	}
	m, err := app.NewMedia(ctx, s.Cfg, app.MediaOptions{DB: s.DB, S3: s3, Now: s.World.Clock, DrainTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.stop("media")
		m.Producer.Close()
	})
	s.start("media", m.Components...)
	return s3
}

// Stop shuts the stack down.
func (s *Stack) Stop() {
	s.mu.Lock()
	names := make([]string, 0, len(s.groups))
	for n := range s.groups {
		names = append(names, n)
	}
	s.mu.Unlock()
	var wg sync.WaitGroup
	for _, n := range names {
		wg.Go(func() { s.stop(n) })
	}
	wg.Wait()
}

func (s *Stack) crawler() *app.Crawler {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Crawler
}

// Queue starts a check of the account behind ref as job, with the
// account's stored state in its scope, as the scheduler sets it (M6):
// the user id and secUid once known (so a renamed account is still found),
// and when the account and its profile page were last read.
func (s *Stack) Queue(t *testing.T, job, ref string, mode commonv1.CrawlMode) {
	t.Helper()
	ctx := context.Background()
	sc := task.ScopeFromRef(ref)
	if sc.Username != "" {
		var (
			userID           int64
			sec, username    string
			refreshed, paged *time.Time
		)
		err := s.DB.QueryRow(ctx, `SELECT a.user_id, a.sec_uid, a.username, a.profile_refreshed_at, a.page_read_at
			FROM account_usernames u JOIN accounts a USING (user_id) WHERE lower(u.username) = lower($1)
			ORDER BY u.last_seen_at DESC LIMIT 1`, sc.Username).Scan(&userID, &sec, &username, &refreshed, &paged)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
		case err != nil:
			t.Fatal(err)
		default:
			sc.UserId, sc.SecUid, sc.Username = userID, sec, username
			sc.AccountSeenAt, sc.PageSeenAt = ts(refreshed), ts(paged)
		}
	}
	full := mode == commonv1.CrawlMode_CRAWL_MODE_FULL
	lane := tkstaskv1.Lane_LANE_P1
	if full {
		lane = tkstaskv1.Lane_LANE_P2
	}
	root := task.NewAccount(job, lane, mode, sc, task.DefaultLimits(s.Cfg.Limits, s.Cfg.TT, full))
	if err := s.crawler().Deps.Start(ctx, root); err != nil {
		t.Fatal(err)
	}
}

// Wait waits until every job has nothing pending and the persister has
// written every record published so far; it returns the jobs' statuses.
func (s *Stack) Wait(t *testing.T, timeout time.Duration, ids ...string) map[string]jobs.Status {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out := map[string]jobs.Status{}
	for _, id := range ids {
		for {
			st, err := s.Tracker.Status(ctx, id)
			if err == nil && st.Spawned > 0 && st.Pending <= 0 {
				out[id] = st
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("job %s did not finish: %+v (%v)", id, st, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	s.WaitPersisted(t, ctx)
	return out
}

// WaitPersisted waits until the persister committed every record published
// so far, follow links included.
func (s *Stack) WaitPersisted(t *testing.T, ctx context.Context) {
	t.Helper()
	names := make([]string, len(topics.Persisted))
	for i, tp := range topics.Persisted {
		names[i] = s.Cfg.Kafka.TopicPrefix + tp
	}
	ends, err := kafka.EndOffsets(ctx, s.Producer.Client(), names...)
	if err != nil {
		t.Fatal(err)
	}
	for {
		ok, err := kafka.GroupCaughtUp(ctx, s.Producer.Client(), s.Cfg.Kafka.TopicPrefix+ttpersist.Group, ends)
		if err == nil && ok {
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("the persister did not catch up: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func ts(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}
