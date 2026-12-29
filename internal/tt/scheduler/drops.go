package scheduler

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
)

// An account's number of videos falling by dropPosts, or by dropShare of it
// and at least dropMin, means it removed posts, also ones older than the
// daily walk reaches (owner D-168).
const (
	dropPosts = 10
	dropMin   = 3
	dropShare = 0.2
)

// WalkAfterDrops makes the deepest metrics walk due for accounts whose
// video count fell since it last ended: the walk finds the posts that are
// gone and checks each on its page. A fall counts once, since a walk that
// ends after it covers it, and it costs no request: the counts are the ones
// every profile read and list check store. It returns how many accounts.
func (p *Planner) WalkAfterDrops(ctx context.Context) (int64, error) {
	if !p.Cfg.TT.Posts.Unavailable.Enabled {
		return 0, nil
	}
	deepest, ok := DueWalk(p.Cfg.TT.Freshness.MetricsWalks, nil, p.now())
	if !ok {
		return 0, nil
	}
	tag, err := p.DB.Exec(ctx, `
		WITH counts AS (
			SELECT user_id, captured_at, video_count,
				lag(video_count) OVER (PARTITION BY user_id ORDER BY captured_at) AS before
			FROM account_snapshots WHERE captured_at > $2::timestamptz - interval '7 days' AND video_count IS NOT NULL),
		falls AS (
			SELECT user_id, max(captured_at) AS at FROM counts
			WHERE before - video_count >= $3 OR (before - video_count >= $4 AND before - video_count >= $5::float8 * before)
			GROUP BY user_id)
		UPDATE account_schedule s SET walks = s.walks - $1::text
		FROM falls f WHERE f.user_id = s.user_id AND s.enabled AND s.admitted_at IS NOT NULL
		  AND (s.walks->>$1)::timestamptz < f.at`, WalkKey(deepest), p.now(), dropPosts, dropMin, dropShare)
	if err != nil {
		return 0, fmt.Errorf("planner: walks after drops: %w", err)
	}
	n := tag.RowsAffected()
	if n > 0 {
		metrics.PostDrops.Add(float64(n))
		slog.Info("planner: accounts removed posts; their year is walked again", "accounts", n)
	}
	return n, nil
}
