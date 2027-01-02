package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/discovery"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/dispatch"
)

// Discovery is the leader's discovery loop (docs/tiktok/discovery-plan.md
// §4, §7, §8, §9): it moves the discovered accounts that went quiet to the
// dormant list, registers the found accounts their entry check qualified,
// counts the people the persister saw in monitored accounts' posts, bios
// and comments (part B) and on their following and followers lists (part
// D), sends found accounts to their entry checks, puts back the checks
// whose job ended without a decision, sends monitored accounts' due lists
// to be read (part D), and sends due discovery pages (searches, hashtags,
// sounds, related posts, the feed) to be read (part C). It does nothing
// while tt.discovery.enabled is off.
type Discovery struct {
	D        *discovery.Discoverer
	Dispatch *dispatch.Dispatcher
	// RecoverAfter: a check whose job ended undecided this long after it
	// was queued goes back to the queue (default 15 minutes).
	RecoverAfter time.Duration
	// CountFor bounds the time a tick spends counting part B's sightings
	// (default 10 seconds); the rest waits for the next tick.
	CountFor time.Duration

	// Shared, when set, says whether the shared addresses can be used: the
	// work given to them (tt.proxy.shared.work) is not started while not.
	Shared interface{ IsOpen(context.Context) bool }

	client uuid.UUID
	// refreshed is when part C last picked the hashtags and sounds
	// monitored accounts use; boots turns the accounts reads bootstrap on.
	refreshed time.Time
	boots     int
}

// Tick runs one round.
func (s *Discovery) Tick(ctx context.Context) error {
	cfg := s.D.Cfg
	if !cfg.TT.Discovery.Enabled {
		return nil
	}
	if s.client == uuid.Nil {
		id, err := discovery.EnsureClient(ctx, s.D.DB, cfg.TT.Discovery.Client)
		if err != nil {
			return err
		}
		s.client = id
	}
	batch := cfg.Scheduler.PlannerBatch
	if cfg.TT.Discovery.QuietMoves {
		if n, err := s.D.Quiet(ctx, batch); err != nil {
			return err
		} else if n > 0 {
			slog.Info("discovery: quiet accounts moved to the dormant list", "accounts", n)
		}
	} else if n, err := s.D.Restore(ctx, batch); err != nil {
		// Discovered accounts stay monitored like the owner's (D-076).
		return err
	} else if n > 0 {
		slog.Info("discovery: dormant accounts back under monitoring", "accounts", n)
	}
	if n, err := s.D.Admit(ctx, s.client, batch); err != nil {
		return err
	} else if n > 0 {
		slog.Info("discovery: accounts added", "accounts", n)
	}
	after := s.RecoverAfter
	if after <= 0 {
		after = 15 * time.Minute
	}
	if _, err := s.D.Recover(ctx, after); err != nil {
		return err
	}
	if err := s.count(ctx); err != nil {
		return err
	}
	if err := s.start(ctx); err != nil {
		return err
	}
	if err := s.follows(ctx); err != nil {
		return err
	}
	if err := s.pages(ctx); err != nil {
		return err
	}
	if err := s.topics(ctx); err != nil {
		return err
	}
	if cfg.TT.Discovery.Analysis {
		// Discovered keywords past their expiry stop being searched.
		if _, err := discovery.ExpireKeywords(ctx, s.D.DB, time.Now().UTC()); err != nil {
			return err
		}
	}
	counts, err := discovery.Counts(ctx, s.D.DB)
	if err != nil {
		return err
	}
	for _, st := range []string{discovery.StatePending, discovery.StateChecking, discovery.StateQualified, discovery.StateAdded,
		discovery.StateNotIraqi, discovery.StateDormant, discovery.StateBlocked} {
		metrics.DiscoveryCandidates.WithLabelValues(st).Set(float64(counts[st]))
	}
	return nil
}

// count counts part B's sightings, a batch at a time, until none is left
// or CountFor has passed, and publishes the backlog.
func (s *Discovery) count(ctx context.Context) error {
	batch := s.D.Cfg.TT.Discovery.CountBatch
	limit := s.CountFor
	if limit <= 0 {
		limit = 10 * time.Second
	}
	deadline := time.Now().Add(limit)
	total := 0
	for {
		n, err := s.D.Count(ctx, batch)
		if err != nil {
			return err
		}
		total += n
		if n < batch || time.Now().After(deadline) {
			break
		}
	}
	if total > 0 {
		slog.Info("discovery: sightings counted", "sightings", total)
	}
	left, err := discovery.Uncounted(ctx, s.D.DB)
	if err != nil {
		return err
	}
	metrics.DiscoverySightingsBacklog.Set(float64(left))
	return nil
}

// start sends pending found accounts to their entry checks, up to the
// batch and the fleet-wide cap of running checks, in the backfill lane
// (which the budget pauses: discovery waits, monitoring does not).
func (s *Discovery) start(ctx context.Context) error {
	ec := s.D.Cfg.TT.Discovery.Entry
	// Checks beyond the cap (it was lowered) are cancelled: they would
	// hold the exits' page loads until they end.
	excess, err := s.D.Excess(ctx, ec.MaxRunning)
	if err != nil {
		return err
	}
	for _, id := range excess {
		if err := s.Dispatch.Cancel(ctx, id); err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
	}
	if len(excess) > 0 {
		slog.Info("discovery: entry checks over the cap cancelled", "checks", len(excess), "max_running", ec.MaxRunning)
	}
	// A cancelled check's account goes back to the queue now, not when its
	// job's tasks are next taken from their queue.
	if n, err := s.D.ReleaseCancelled(ctx); err != nil {
		return err
	} else if n > 0 {
		slog.Info("discovery: cancelled entry checks released", "checks", n)
	}
	if s.waits(ctx, config.SharedEntry) {
		return nil
	}
	running, err := s.D.Running(ctx)
	if err != nil {
		return err
	}
	claimed, err := s.D.Claim(ctx, min(ec.Batch, ec.MaxRunning-running))
	if err != nil {
		return err
	}
	for _, c := range claimed {
		// The job's id is recorded first: the job may end before Create
		// returns.
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		if err := s.D.Started(ctx, c.Ref, id); err != nil {
			return err
		}
		client := s.client
		if _, _, err := s.Dispatch.Create(ctx, dispatch.Request{ClientID: &client, Kind: dispatch.KindEntry, JobID: id,
			Lane: tkstaskv1.Lane_LANE_P2, AccountRef: c.Ref, UserID: c.UserID, Username: c.Username}, 0); err != nil {
			slog.Warn("discovery: entry check not started", "account", c.Ref, "err", err)
			if err := s.D.Unclaim(ctx, c.Ref); err != nil {
				return err
			}
		}
	}
	return nil
}

// waits reports whether work goes through the shared addresses and they
// can't be used now.
func (s *Discovery) waits(ctx context.Context, work string) bool {
	return s.D.Cfg.TT.Proxy.Shared.Takes(work) && s.Shared != nil && !s.Shared.IsOpen(ctx)
}

// Entry is the finalizer's hook for entry jobs.
func (s *Discovery) Entry(ctx context.Context, job uuid.UUID, final string, counters map[string]int64) error {
	_, err := s.D.Decide(ctx, discovery.Entry{JobID: job, Final: final, Counters: counters})
	return err
}
