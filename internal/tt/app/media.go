package app

import (
	"context"
	"net/http"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/connect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/run"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/erasure"
	ttmedia "github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/media"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/topics"
)

// Media download consumer groups (the removed Facebook pipeline's were
// tks-media-downloader and tks-media-janitor).
const (
	MediaDownloaderGroup = "tks-tt-media-downloader"
	MediaLedgerGroup     = "tks-tt-media-ledger"
)

// MediaOptions are what tks-media-downloader's caller provides.
type MediaOptions struct {
	// DB is a pool pinned to schema tt (ttstore.Open).
	DB *pgxpool.Pool
	S3 *minio.Client
	// HTTP is the downloads' client; nil uses ttmedia.NewHTTPClient.
	HTTP *http.Client
	Now  func() time.Time
	// DrainTimeout bounds how long in-flight downloads run after shutdown
	// starts (default 60 s).
	DrainTimeout time.Duration
}

// Media is tks-media-downloader: the downloader on tks.task.media, the
// ledger of acknowledgements and deletions, and the sweeper that deletes a
// file once every required consumer acknowledged it or at its deadline
// (owner, 2026-11-10, replacing D5; ADR 0007 §29).
type Media struct {
	Downloader *ttmedia.Downloader
	Ledger     *ttmedia.Ledger
	Sweeper    *ttmedia.Sweeper
	Producer   *kafka.Producer
	Components []run.Func
}

// NewMedia builds tks-media-downloader's components. Close the producer
// once they have stopped.
func NewMedia(ctx context.Context, cfg *config.Config, o MediaOptions) (*Media, error) {
	kcfg, err := connect.Kafka(cfg, "-media")
	if err != nil {
		return nil, err
	}
	producer, err := kafka.NewProducer(kcfg)
	if err != nil {
		return nil, err
	}
	ttmedia.WarnExpiry(ctx, o.S3, cfg.S3.MediaBucket)
	hc := o.HTTP
	if hc == nil {
		hc = ttmedia.NewHTTPClient()
	}
	drain := o.DrainTimeout
	if drain <= 0 {
		drain = 60 * time.Second
	}
	m := &Media{Producer: producer,
		Downloader: &ttmedia.Downloader{DB: o.DB, S3: o.S3, Bucket: cfg.S3.MediaBucket, Prefix: cfg.S3.MediaPrefix, Producer: producer, HTTP: hc,
			CookieDomains: cfg.TT.Media.CookieDomains, MaxBytes: cfg.Media.MaxBytes, Presign: cfg.Media.Presign,
			PresignTTL: cfg.Media.PresignTTL, DeleteAfter: cfg.TT.Content.Media.DeleteAfter, Now: o.Now,
			Erasure: &erasure.Suppressor{DB: o.DB, Secret: []byte(cfg.Privacy.AuthorHMACKey)}},
		Ledger: &ttmedia.Ledger{DB: o.DB, Producer: producer, MaxRetryableFailures: cfg.Media.MaxRetryableFailures, Now: o.Now},
	}
	if c := cfg.TT.Content; c.Enabled {
		// The shared contract's hand-off beside tks's own (M15b).
		contract := &ttmedia.Contract{Producer: producer,
			Handoff: content.Handoff{DeleteAfter: c.Media.DeleteAfter, RequiredConsumers: c.Media.RequiredConsumers},
			Options: conformance.Options{Production: c.Production}}
		m.Downloader.Contract, m.Ledger.Contract = contract, contract
	}
	down, err := kafka.NewConsumer(kafka.ConsumerConfig{ClientConfig: kcfg, Group: MediaDownloaderGroup,
		Topics: []string{topics.TaskMedia}, MaxInflight: cfg.Media.Concurrency, DrainTimeout: drain}, m.Downloader.Handle)
	if err != nil {
		producer.Close()
		return nil, err
	}
	ledger, err := kafka.NewConsumer(kafka.ConsumerConfig{ClientConfig: kcfg, Group: MediaLedgerGroup,
		Topics: ttmedia.LedgerTopics(cfg.TT.Content.Enabled), MaxInflight: 32, DrainTimeout: 20 * time.Second}, m.Ledger.Handle)
	if err != nil {
		producer.Close()
		return nil, err
	}
	m.Sweeper = &ttmedia.Sweeper{DB: o.DB, S3: o.S3, Producer: producer, Bucket: cfg.S3.MediaBucket, Prefix: cfg.S3.MediaPrefix,
		RequiredConsumers: cfg.TT.Content.Media.RequiredConsumers,
		DeleteAfter:       cfg.TT.Content.Media.DeleteAfter, Contract: cfg.TT.Content.Enabled,
		Options: conformance.Options{Production: cfg.TT.Content.Production}, Workers: cfg.TT.Content.Media.SweepWorkers, Now: o.Now}
	every := cfg.TT.Content.Media.SweepEvery
	m.Components = []run.Func{down.Run, ledger.Run, func(ctx context.Context) error { return m.Sweeper.Run(ctx, every) },
		func(ctx context.Context) error { return m.Sweeper.RunBacklog(ctx, every) }}
	return m, nil
}
