// Package app wires tks's components from the configuration (docs/tiktok
// ADR 0006 §2): the crawler's stages on tks.task.*, the browser signer and
// the persister on tt.*.v1. Binaries and the end-to-end tests share it, so
// the tests exercise the real wiring. It is internal/app's counterpart for
// TikTok and imports no Facebook code.
package app

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abdullah95k/securebrand-microservices-tiktok/configs"
	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/lanes"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/rawsink"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/media"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/breaker"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/connect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/run"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/browser"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/graphql"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/proxy"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/ratelimit"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/registry"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/session"
	ttclient "github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/client"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/cost"
	ttdetect "github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/detect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/erasure"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/halt"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/shared"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/sign"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/stage"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/topics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// Stages are the crawler's stages: the account stage (post lists and the
// account), the post stage (comments), the thread stage (replies) and the
// retry relay.
var Stages = []string{"account", "post", "thread", "retry"}

// Crawler is a configured tks crawler process.
type Crawler struct {
	Deps     *stage.Deps
	Worker   *stage.Worker
	Registry *registry.DB
	// Signer is the browser signer's pool (nil with tt.signer.mode none or
	// a test signer).
	Signer     *sign.Pool
	Components []run.Func
	// Lanes are the backfill (p2) lanes of every stage, which the traffic
	// budget pauses.
	Lanes []laneRef
	// Halt is the stop switch (tksctl stop): while it is set no task starts
	// and no request goes to TikTok.
	Halt *halt.Gate
	// Budget is the traffic budget's gate (nil without scheduler.budget):
	// it closes Lanes while the budget holds backfill back. Its Run
	// refreshes it every 15 seconds; Refresh does it now.
	Budget *ratelimit.BudgetGate
}

type laneRef struct {
	s    *lanes.Scheduler
	lane int // index of the p2 lane in s
	max  int // its configured cap
}

// CrawlerOptions customise construction (tests).
type CrawlerOptions struct {
	// Stages to run (default Stages).
	Stages      []string
	DoerFactory session.DoerFactory // nil = fingerprinted tls-client
	RawS3       *minio.Client       // nil disables raw capture
	// Signer replaces the browser signer's pages (tests; tt.signer.mode
	// still decides whether calls are signed).
	Signer ttclient.URLSigner
	// DrainTimeout bounds how long in-flight tasks may run at shutdown
	// before they are abandoned (default 75s).
	DrainTimeout time.Duration
}

// rawFlush is how often a crawler writes its raw answers: fewer, larger
// objects keep an erasure's read of all of them short.
const rawFlush = 15 * time.Minute

// NewCrawler builds the crawler on schema tt (db: a pool from ttstore.Open):
// identity pool, the TikTok client with its signer, the stages, one
// consumer per stage lane and the retry relays.
func NewCrawler(ctx context.Context, cfg *config.Config, db *pgxpool.Pool, rdb *redis.Client, producer *kafka.Producer, o CrawlerOptions) (*Crawler, error) {
	tc := cfg.TT
	seedBytes, err := configs.FS.ReadFile(tc.OperationSeed)
	if err != nil {
		return nil, fmt.Errorf("operation seed: %w", err)
	}
	seed, err := registry.ParseSeed(seedBytes)
	if err != nil {
		return nil, err
	}
	reg, err := registry.NewDBFrom(ctx, db, ttstore.Registry, seed)
	if err != nil {
		return nil, err
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, err := session.LoadFingerprints(fpBytes)
	if err != nil {
		return nil, err
	}
	stages := o.Stages
	if len(stages) == 0 {
		stages = Stages
	}
	pc := tc.Proxy
	if slices.Contains(stages, "account") {
		// Found accounts' checks and discovery's pages ride its topics.
		if pc, err = proxy.WithShared(pc); err != nil {
			return nil, err
		}
	}
	proxies, err := proxy.New(pc)
	if err != nil {
		return nil, err
	}
	slots := cfg.Crawler.Slots
	if slots <= 0 {
		for _, v := range cfg.Crawler.Lanes {
			slots += v
		}
	}
	pool, err := session.NewPool(session.PoolConfig{
		BaseURL: tc.BaseURL, Profile: tc.FingerprintProfile, Profiles: tc.FingerprintProfiles,
		Timeout:     tc.RequestTimeout,
		IdentityRPS: tc.IdentityRPS, IdentityBurst: tc.IdentityBurst,
		MaxRequestsMin: tc.IdentityMaxRequestsMin, MaxRequestsMax: tc.IdentityMaxRequestsMax,
		MaxPerTier: max(16, slots*len(stages)*13/10),
		TierMax:    cfg.TT.Proxy.MaxIdentities,
		TierRPS:    cfg.TT.Proxy.IdentityRPS,
		// Identities (their page values and cookies) and the exits' page-load
		// pacing outlive a restart, so a new crawler does not load a page on
		// every exit at once (fbs 2198746, 5d03830, 27d2062).
		Store: &session.RedisStore{R: rdb, NS: cfg.Kafka.TopicPrefix},
	}, proxies, fps, o.DoerFactory)
	if err != nil {
		return nil, err
	}
	// The identities the last crawler left (SaveSessions as it stopped, or
	// its last checkpoint if it died): resuming them spares their page loads.
	if n, err := pool.Resume(ctx); err != nil {
		slog.Warn("saved sessions not resumed", "resumed", n, "err", err)
	} else {
		slog.Info("saved sessions resumed", "sessions", n)
	}
	rules, err := ttdetect.Rules().Apply(detect.Overrides(tc.Detect))
	if err != nil {
		return nil, fmt.Errorf("tt.detect: %w", err)
	}
	client := &graphql.Client{
		Registry: reg, Rules: rules, Limiter: ratelimit.NewRedis(rdb),
		PageRPS: tc.AccountRPS, PageRPSFast: tc.AccountRPSP0, GlobalRPS: tc.GlobalRPS,
		Builder:  ttclient.Builder{AcceptLanguage: tc.AcceptLanguage},
		Decode:   ttclient.Decode,
		Breakers: breaker.New(tc.QueryBreaker),
	}
	gate := halt.NewGate(rdb, cfg.Kafka.TopicPrefix)
	client.Halt = gate
	client.Breakers.OnChange = func(key string, from, to breaker.State) {
		metrics.BreakerState.WithLabelValues("query:" + key).Set(float64(to))
		slog.Warn("tt: operation breaker", "operation", key, "from", from.String(), "to", to.String())
	}
	c := &Crawler{Registry: reg, Halt: gate}
	var guard *shared.Guard
	if tc.Proxy.Shared.Addresses > 0 {
		guard = &shared.Guard{R: rdb, NS: cfg.Kafka.TopicPrefix, Cfg: tc.Proxy.Shared}
		proxies.Apart = guard.Observe
	}
	// Comments and replies are signed by TikTok's own script in a browser
	// page (build brief D11); everything else goes out as built.
	signer := o.Signer
	if signer == nil && tc.Signer.Mode == config.SignerRemote {
		// tks-signer's pages (M9d): this process runs no browser.
		signer = sign.NewRemote(tc.Signer.RemoteURL, tc.Signer.SignTimeout, tc.Signer.PageTimeout)
	}
	if signer == nil && tc.Signer.Mode == config.SignerBrowser {
		c.Signer = sign.New(tc.Signer, sign.BrowserOpener(sign.BrowserConfig{Binary: tc.Browser.Binary, NoSandbox: tc.Browser.NoSandbox,
			AcceptLanguage: tc.AcceptLanguage, CallTimeout: tc.Signer.PageTimeout, Freeze: tc.Signer.Freeze, Lite: tc.Signer.Lite}))
		signer = c.Signer
	}
	if signer != nil {
		client.Signer = ttclient.SignerFor(tc.Signer.Mode, signer)
	}
	loader := &session.Loader{Rules: rules, AcceptLanguage: tc.AcceptLanguage, Hooks: ttclient.Hooks(), Gate: proxies, Halt: gate}
	if tc.Browser.Enabled {
		b, err := browser.NewBootstrapper(tc.Browser, tc.AcceptLanguage, ttclient.Hooks())
		if err != nil {
			return nil, fmt.Errorf("tt.browser is enabled: %w", err)
		}
		b.Rules = rules
		loader.Browser = b
	}
	deps := &stage.Deps{
		Cfg: cfg, Pool: pool, Proxies: proxies, Shared: guard, Loader: loader, Client: client,
		Producer: producer, Jobs: jobs.New(rdb), Ckpt: checkpoint.New(rdb), DB: db,
		Emit: &emit.Emitter{Producer: producer, HMACKey: []byte(cfg.Privacy.AuthorHMACKey),
			Pseudonymize: cfg.Privacy.PIIMode == "pseudonymized"},
	}
	worker := &stage.Worker{D: deps, MaxAttempts: uint32(cfg.Crawler.MaxAttempts), MaxTotalAttempts: uint32(cfg.Crawler.MaxTotalAttempts),
		MaxWaits: uint32(cfg.Crawler.MaxWaits), LeaseTTL: cfg.Crawler.LeaseTTL,
		Stages: map[tkstaskv1.Kind]stage.Stage{
			tkstaskv1.Kind_KIND_ACCOUNT: &stage.AccountStage{D: deps},
			tkstaskv1.Kind_KIND_POST:    &stage.PostStage{D: deps},
			tkstaskv1.Kind_KIND_THREAD:  &stage.ThreadStage{D: deps},
			// Discovery's entry checks ride the account stage's topics.
			tkstaskv1.Kind_KIND_ENTRY: &stage.EntryStage{A: &stage.AccountStage{D: deps}},
			// So do discovery part D's list reads (unsigned).
			tkstaskv1.Kind_KIND_FOLLOWS: &stage.FollowsStage{D: deps},
			// And part C's discovery page reads (signed).
			tkstaskv1.Kind_KIND_DISCOVER: &stage.DiscoverStage{D: deps},
		}}
	c.Deps, c.Worker = deps, worker
	c.Components = []run.Func{
		gate.Run,
		func(ctx context.Context) error { return reg.Run(ctx, tc.RegistryRefresh) },
		// Identities of crawlers that stop after this one started (a rolling
		// update starts the new pod first).
		func(ctx context.Context) error { return pool.RunResume(ctx, time.Minute) },
		// This crawler's identities, for the next one even if this one dies
		// without saving them.
		func(ctx context.Context) error { return pool.RunCheckpoint(ctx, session.CheckpointEvery) },
	}
	if c.Signer != nil {
		// The pages close with the process.
		c.Components = append(c.Components, func(ctx context.Context) error {
			<-ctx.Done()
			c.Signer.Close()
			return nil
		}, func(ctx context.Context) error {
			// Their browser time, priced by tks's cost (A5).
			return cost.RunBrowserTime(ctx, rdb, cfg.Kafka.TopicPrefix, c.Signer, time.Minute)
		})
	}
	// The reporter feeds both AIMD (block rate) and the traffic budget.
	if tc.AIMD.Enabled || cfg.Scheduler.Budget.Enabled {
		rep := ratelimit.NewReporter(rdb, cfg.Kafka.TopicPrefix)
		client.Outcomes = rep
		c.Components = append(c.Components, rep.Run)
	}
	if tc.AIMD.Enabled {
		ceil := ratelimit.NewCeiling(rdb, cfg.Kafka.TopicPrefix, tc.GlobalRPS)
		client.Ceiling = ceil
		c.Components = append(c.Components, ceil.Run)
	}
	if o.RawS3 != nil && tc.CaptureRaw != "none" {
		// Raw answers are kept for good unless tt.retention.raw_payload_days
		// is set (a bucket lifecycle rule then expires them).
		if days := cfg.TT.Retention.RawPayloadDays; days > 0 {
			media.RawLifecycle(ctx, o.RawS3, cfg.S3.RawBucket, days)
		}
		sink := rawsink.New(o.RawS3, cfg.S3.RawBucket)
		sink.KeepPrefix, sink.RestPrefix = cfg.S3.RawKeepPrefix, cfg.S3.RawRestPrefix
		// all: every answer (the sample kept for good, the rest under the
		// rest prefix); sample: failures and the sample only.
		sink.KeepRest = tc.CaptureRaw == "all"
		if tc.CaptureRaw == "all" || tc.CaptureRaw == "sample" {
			sink.Sample = tc.CaptureRawSample
		}
		sink.Filter = (&erasure.Suppressor{DB: db, Secret: []byte(cfg.Privacy.AuthorHMACKey)}).RawLines
		client.Raw, client.CaptureAll = sink, tc.CaptureRaw == "all" || tc.CaptureRaw == "sample"
		c.Components = append(c.Components, func(ctx context.Context) error { return sink.Run(ctx, rawFlush) })
	}
	kcfg, err := connect.Kafka(cfg, "-crawler")
	if err != nil {
		return nil, err
	}
	if err := c.consumers(cfg, kcfg, producer, stages, o.DrainTimeout); err != nil {
		return nil, err
	}
	if cfg.Scheduler.Budget.Enabled && len(c.Lanes) > 0 {
		// The daily budget pauses backfills by closing the p2 lanes.
		gate := ratelimit.NewBudgetGate(rdb, cfg.Kafka.TopicPrefix)
		gate.OnChange = func(st ratelimit.BudgetState) {
			for _, l := range c.Lanes {
				n := l.max
				if st.PauseP2 {
					n = 0
				}
				l.s.SetMax(l.lane, n)
			}
			slog.Warn("budget: backfill lane", "paused", st.PauseP2, "why", st.Explanation)
		}
		c.Budget = gate
		c.Components = append(c.Components, gate.Run)
	}
	return c, nil
}

// handle runs a task once tks is not stopped (tksctl stop): a stopped
// crawler holds its tasks, uncommitted, until it starts again.
func (c *Crawler) handle(ctx context.Context, rec *kgo.Record) error {
	if err := c.Halt.Wait(ctx); err != nil {
		return err
	}
	return c.Worker.Handle(ctx, rec)
}

// ConsumerGroup is a stage lane's consumer group, apart from the copied
// Facebook pipeline's (tks-crawler-<stage>-<lane>).
func ConsumerGroup(stage string, lane tkstaskv1.Lane) string {
	return "tks-tt-crawler-" + stage + "-" + topics.LaneName(lane)
}

// SaveSessions keeps the crawler's identities and its exits' page-load
// pacing for the next crawler to resume at once. Call it once the crawler
// stopped; a crawler that dies without it leaves its last checkpoint.
func (c *Crawler) SaveSessions(ctx context.Context) {
	if n, err := c.Deps.Pool.Save(ctx); err != nil {
		slog.Warn("sessions not saved", "err", err)
	} else {
		slog.Info("sessions saved for the next start", "sessions", n)
	}
}

func (c *Crawler) consumers(cfg *config.Config, kcfg kafka.ClientConfig, producer *kafka.Producer, stages []string, drain time.Duration) error {
	if drain <= 0 {
		drain = 75 * time.Second
	}
	kinds := map[string]tkstaskv1.Kind{"account": tkstaskv1.Kind_KIND_ACCOUNT, "post": tkstaskv1.Kind_KIND_POST,
		"thread": tkstaskv1.Kind_KIND_THREAD}
	for _, s := range stages {
		s = strings.TrimSpace(s)
		if s == "retry" {
			relays, err := stage.RetryRelays(kcfg, producer)
			if err != nil {
				return err
			}
			for _, r := range relays {
				c.Components = append(c.Components, r.Run)
			}
			continue
		}
		kind, ok := kinds[s]
		if !ok {
			return fmt.Errorf("unknown stage %q (want %s)", s, strings.Join(Stages, ", "))
		}
		sched := laneScheduler(cfg.Crawler, s)
		if sched != nil {
			c.Lanes = append(c.Lanes, laneRef{s: sched, lane: 2, max: cfg.Crawler.Lanes["p2"]})
		}
		for i, lane := range []tkstaskv1.Lane{tkstaskv1.Lane_LANE_P0, tkstaskv1.Lane_LANE_P1, tkstaskv1.Lane_LANE_P2} {
			n := cfg.Crawler.Lanes[topics.LaneName(lane)]
			if n <= 0 {
				continue
			}
			var shared kafka.Slots
			switch {
			case sched != nil:
				shared = lanes.Slots{S: sched, Lane: i}
			case lane == tkstaskv1.Lane_LANE_P2:
				// Fixed slots: backfills still get a scheduler of their own so
				// the budget can pause them.
				own := lanes.New(n, lanes.Lane{Name: "p2", Max: n})
				c.Lanes = append(c.Lanes, laneRef{s: own, lane: 0, max: n})
				shared = lanes.Slots{S: own, Lane: 0}
			}
			cons, err := kafka.NewConsumer(kafka.ConsumerConfig{
				ClientConfig: kcfg, Group: ConsumerGroup(s, lane), Topics: []string{topics.Task(kind, lane)},
				MaxInflight: n, MaxInflightPerPartition: cfg.Crawler.MaxInflightPerPartition, DrainTimeout: drain,
				Slots: shared,
			}, c.handle)
			if err != nil {
				return err
			}
			c.Components = append(c.Components, cons.Run)
		}
		slog.Info("stage enabled", "stage", s)
	}
	return nil
}

// laneScheduler shares a stage's slots between its lanes, or returns nil
// when crawler.slots is 0 (fixed slots per lane).
func laneScheduler(c config.Crawler, stage string) *lanes.Scheduler {
	if c.Slots <= 0 {
		return nil
	}
	var ls []lanes.Lane
	for _, name := range []string{"p0", "p1", "p2"} {
		ls = append(ls, lanes.Lane{Name: name, Max: c.Lanes[name], Min: c.LaneMin})
	}
	s := lanes.New(c.Slots, ls...)
	s.OnChange = func(lane string, used, waiting int) {
		metrics.LaneSlots.WithLabelValues(stage, lane, "used").Set(float64(used))
		metrics.LaneSlots.WithLabelValues(stage, lane, "waiting").Set(float64(waiting))
	}
	return s
}
