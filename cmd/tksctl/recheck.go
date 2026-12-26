package main

import (
	"context"
	"flag"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/app"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/scheduler"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// commentsRecheck has posts read again whose comments fall far short of
// TikTok's count though they were read to the end. It prints counts only.
func commentsRecheck(ctx context.Context, cfg *config.Config, args []string) (*scheduler.RecheckResult, error) {
	fs := flag.NewFlagSet("comments recheck", flag.ExitOnError)
	o := scheduler.RecheckOptions{Walks: cfg.TT.Freshness.MetricsWalks}
	fs.Int64Var(&o.MinComments, "min-comments", 100, "only posts TikTok counts at least this many comments on")
	fs.Float64Var(&o.Below, "below", 0.8, "only posts with less than this share of them stored")
	fs.IntVar(&o.PerAccount, "per-account", 4, "at most this many posts of an account (0: all)")
	fs.IntVar(&o.Max, "max", 40, "at most this many posts (0: all)")
	apply := fs.Bool("apply", false, "do it; without it the posts are only counted")
	_ = fs.Parse(args)
	o.DryRun = !*apply
	rdb, err := app.OpenRedis(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rdb.Close() }()
	db, err := ttstore.OpenConfig(ctx, cfg.Postgres, 2)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	res, err := scheduler.RecheckShort(ctx, db, checkpoint.New(rdb), o)
	return &res, err
}
