package scheduler

import (
	"context"
	"encoding/json"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
)

// ScoreFacts are what an account's score is computed from.
type ScoreFacts struct {
	Followers int64
	// Posts made within the rate window, and the newest post's time.
	Posts  int64
	Newest *time.Time
	// Active: the account's status is active (not private, banned or gone).
	Active bool
	// Owner: registered by an owner (relevance 1); otherwise IraqScore is
	// the discovery candidate's score (nil: unknown, counted as 0).
	Owner     bool
	IraqScore *float64
}

// ScoreParts are the three parts of a score, each from 0 to 1.
type ScoreParts struct {
	Reach     float64 `json:"reach"`
	Relevance float64 `json:"relevance"`
	Activity  float64 `json:"activity"`
	Quiet     bool    `json:"quiet,omitempty"`
}

// Score is an account's score (0 to 1), its parts and its tier
// (scheduler.score; owner D-027).
func Score(f ScoreFacts, cfg *config.Config, now time.Time) (float64, ScoreParts, string) {
	sc, sch := cfg.Scheduler.Score, cfg.Scheduler
	var p ScoreParts
	p.Reach = clamp01(math.Log10(float64(max(f.Followers, 0))+1) / 7)
	days := sch.RateWindow.Hours() / 24
	if days <= 0 {
		days = 14
	}
	full := sc.ActivityFull
	if full <= 0 {
		full = 3
	}
	perDay := float64(f.Posts) / days
	p.Activity = clamp01(math.Log10(1+perDay*7) / math.Log10(1+full*7))
	switch {
	case f.Owner:
		p.Relevance = 1
	case f.IraqScore != nil && cfg.TT.Discovery.Score.Pass > 0:
		p.Relevance = clamp01(*f.IraqScore / cfg.TT.Discovery.Score.Pass)
	}
	p.Quiet = !f.Active || f.Newest == nil || (sch.DormantAfter > 0 && f.Newest.Before(now.Add(-sch.DormantAfter)))
	if p.Quiet {
		p.Activity = 0
	}
	w := sc.Reach + sc.Relevance + sc.Activity
	if w <= 0 {
		return 0, p, lastTier(sch.Tiers)
	}
	score := (sc.Reach*p.Reach + sc.Relevance*p.Relevance + sc.Activity*p.Activity) / w
	score = math.Round(score*1000) / 1000
	if p.Quiet {
		return score, p, lastTier(sch.Tiers)
	}
	for _, t := range sch.Tiers {
		if score >= t.MinScore {
			return score, p, t.Name
		}
	}
	return score, p, lastTier(sch.Tiers)
}

func lastTier(ts []config.Tier) string {
	if len(ts) == 0 {
		return "T2"
	}
	return ts[len(ts)-1].Name
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) || v < 0 {
		return 0
	}
	return math.Min(v, 1)
}

// Scorer scores the monitored accounts due a score (never scored, or
// scored more than scheduler.score.every ago) and sets their tiers. It
// runs on the leader.
type Scorer struct {
	DB  *pgxpool.Pool
	Cfg *config.Config
	Now func() time.Time
}

func (s *Scorer) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

// Tick scores one batch; it returns how many accounts it scored.
func (s *Scorer) Tick(ctx context.Context) (int, error) {
	sc := s.Cfg.Scheduler.Score
	if !sc.Enabled {
		return 0, nil
	}
	every, batch := sc.Every, sc.Batch
	if every <= 0 {
		every = time.Hour
	}
	if batch <= 0 {
		batch = 2000
	}
	now := s.now()
	window := s.Cfg.Scheduler.RateWindow
	if window <= 0 {
		window = 14 * 24 * time.Hour
	}
	n := 0
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			WITH due AS (
				SELECT account_ref, user_id, origin FROM account_schedule
				WHERE enabled AND (scored_at IS NULL OR scored_at < $1::timestamptz - make_interval(secs => $2))
				ORDER BY scored_at NULLS FIRST LIMIT $3 FOR UPDATE SKIP LOCKED
			)
			SELECT d.account_ref, d.origin = 'owner', coalesce(a.follower_count, 0), coalesce(a.status, 'active') = 'active',
				coalesce(p.posts, 0), p.newest, c.score
			FROM due d
			LEFT JOIN accounts a ON a.user_id = d.user_id
			LEFT JOIN LATERAL (SELECT count(*) FILTER (WHERE created_at >= $1::timestamptz - make_interval(secs => $4)) AS posts,
					max(created_at) AS newest
				FROM post_index WHERE user_id = d.user_id) p ON d.user_id IS NOT NULL
			LEFT JOIN LATERAL (SELECT score FROM discovery_candidates WHERE schedule_ref = d.account_ref
				ORDER BY score DESC NULLS LAST LIMIT 1) c ON d.origin = 'discovery'`,
			now, every.Seconds(), batch, window.Seconds())
		if err != nil {
			return err
		}
		type scored struct {
			ref, tier string
			score     float64
			parts     []byte
		}
		var out []scored
		for rows.Next() {
			var ref string
			var f ScoreFacts
			if err := rows.Scan(&ref, &f.Owner, &f.Followers, &f.Active, &f.Posts, &f.Newest, &f.IraqScore); err != nil {
				rows.Close()
				return err
			}
			score, parts, tier := Score(f, s.Cfg, now)
			b, _ := json.Marshal(parts)
			out = append(out, scored{ref, tier, score, b})
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, o := range out {
			if _, err := tx.Exec(ctx, `UPDATE account_schedule SET score = $2, score_parts = $3, scored_at = $4,
					tier_changed_at = CASE WHEN tier <> $5 THEN $4 ELSE tier_changed_at END, tier = $5
				WHERE account_ref = $1`, o.ref, o.score, o.parts, now, o.tier); err != nil {
				return err
			}
		}
		n = len(out)
		return nil
	})
	if err != nil {
		return n, err
	}
	return n, s.gauges(ctx)
}

// gauges sets tks_accounts_by_tier.
func (s *Scorer) gauges(ctx context.Context) error {
	rows, err := s.DB.Query(ctx, `SELECT tier, count(*) FROM account_schedule WHERE enabled GROUP BY 1`)
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := map[string]float64{}
	for rows.Next() {
		var t string
		var c int64
		if err := rows.Scan(&t, &c); err != nil {
			return err
		}
		seen[t] = float64(c)
	}
	for _, t := range s.Cfg.Scheduler.Tiers {
		metrics.AccountsByTier.WithLabelValues(t.Name).Set(seen[t.Name])
	}
	return rows.Err()
}
