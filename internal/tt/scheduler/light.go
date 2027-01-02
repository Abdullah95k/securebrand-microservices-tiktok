package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/dispatch"
)

// Ways an account is followed (account_schedule.following).
const (
	FollowFull  = "full"
	FollowLight = "light"
)

// followedLight is whether an account_schedule row (s) that is not HOT now is
// followed lightly. A found account not placed yet starts lightly: a wrong guess
// costs a check interval, a year's read for nothing costs more.
const followedLight = `(coalesce(s.following = 'light', false) OR (s.following IS NULL AND s.origin = 'discovery' AND NOT s.important))`

// followedLightly says how a new post of a list job's account would be read
// now, for the job's coverage ("tt.light"): 0 in full, 1 lightly; in record
// mode, how it would be. nil: the job reads no account's list, or nobody
// follows the account. Never why, and nowhere else: who is marked important
// is confidential.
func followedLightly(ctx context.Context, db *pgxpool.Pool, cfg *config.Config, kind, ref string, userID *int64) *int64 {
	if cfg == nil || kind != dispatch.KindScheduled && kind != dispatch.KindBackfill && kind != dispatch.KindOnDemand {
		return nil
	}
	var light bool
	if err := db.QueryRow(ctx, `SELECT NOT (s.hot AND $3) AND `+followedLight+` FROM account_schedule s
		WHERE s.enabled AND (s.account_ref = $1 OR s.user_id = $2) ORDER BY s.account_ref = $1 DESC, s.created_at LIMIT 1`,
		ref, userID, cfg.TT.Hot.Enabled).Scan(&light); err != nil {
		return nil // not followed, or not known: the counter is left out
	}
	n := int64(0)
	if light && cfg.TT.Light.Mode != config.LightOff {
		n = 1
	}
	return &n
}

// Levels works out, on the leader, which accounts are followed fully and
// which lightly (tt.light; owner D-232): fully the ones asked for as HOT or
// marked important, and the tt.light.full_top others with the most comments
// a day, by TikTok's own counts of their posts of the last 30 days (an
// account not read yet: by what discovery saw of it). One goes up at once
// and down only after tt.light.down_after below the line less a tenth, so
// that nobody flips daily; an account placed for the first time goes where
// it belongs.
type Levels struct {
	DB  *pgxpool.Pool
	Cfg *config.Config
	Now func() time.Time
}

// Tick works the levels out again and publishes their counts. Nothing here
// logs an account: which are marked is the platform's alone to know.
func (l *Levels) Tick(ctx context.Context) error {
	c := l.Cfg.TT.Light
	if c.Mode != config.LightRecord && c.Mode != config.LightOn {
		return nil
	}
	now := time.Now().UTC()
	if l.Now != nil {
		now = l.Now().UTC()
	}
	// An account followed lightly until now gets its last 30 days read at
	// its next check: the walks that go no deeper are due, the deeper ones
	// count as done, or a year would be read at once.
	deep := map[string]time.Time{}
	shallow := []string{}
	if c.On() {
		for _, w := range l.Cfg.TT.Freshness.MetricsWalks {
			if w.Back > time.Duration(c.FirstReadDays)*24*time.Hour {
				deep[WalkKey(w)] = now
			} else {
				shallow = append(shallow, WalkKey(w))
			}
		}
	}
	rows, err := l.DB.Query(ctx, `
		WITH a AS (
			SELECT s.account_ref, s.following, s.below_since, s.posts_per_day,
				s.important OR s.hot_requested_at IS NOT NULL AS must,
				CASE WHEN s.user_id IS NOT NULL AND s.last_success_at IS NOT NULL THEN x.comments / 30.0
					ELSE coalesce(d.per_day, 0) END AS per_day
			FROM account_schedule s
			LEFT JOIN LATERAL (SELECT coalesce(sum(p.comment_count), 0)::float8 AS comments FROM posts p
				WHERE p.user_id = s.user_id AND p.status = 'visible' AND p.created_at > $1::timestamptz - interval '30 days'
				  AND p.created_at <= $1) x ON true
			LEFT JOIN (SELECT schedule_ref, max(comments_per_day) AS per_day FROM discovery_candidates
				WHERE schedule_ref IS NOT NULL GROUP BY 1) d ON d.schedule_ref = s.account_ref
			WHERE s.enabled
		), r AS (
			SELECT *, row_number() OVER (PARTITION BY must ORDER BY per_day DESC, account_ref) AS n FROM a
		), w AS (
			SELECT account_ref, following, below_since,
				must OR (per_day > 0 AND n <= CASE WHEN following = 'full' THEN $2 * 1.1 ELSE $2 END) AS above,
				CASE WHEN NOT must AND posts_per_day < $4 THEN $5::int END AS slow
			FROM r
		), t AS (
			SELECT account_ref, following AS was, slow,
				CASE WHEN above THEN NULL WHEN following = 'full' THEN coalesce(below_since, $1) END AS below,
				CASE WHEN above THEN 'full'
					WHEN following = 'full' AND $1::timestamptz - coalesce(below_since, $1) < make_interval(secs => $3) THEN 'full'
					ELSE 'light' END AS becomes
			FROM w
		), u AS (
			UPDATE account_schedule s SET following = t.becomes,
				below_since = CASE WHEN t.becomes = 'full' THEN t.below END,
				slow_interval_seconds = CASE WHEN t.becomes = 'light' THEN t.slow END,
				walks = CASE WHEN $6 AND t.was = 'light' AND t.becomes = 'full' THEN (s.walks - $7::text[]) || $8::jsonb ELSE s.walks END
			FROM t WHERE s.account_ref = t.account_ref AND (s.following IS DISTINCT FROM t.becomes
				OR s.below_since IS DISTINCT FROM CASE WHEN t.becomes = 'full' THEN t.below END
				OR s.slow_interval_seconds IS DISTINCT FROM CASE WHEN t.becomes = 'light' THEN t.slow END)
			RETURNING t.was, t.becomes
		)
		SELECT becomes, count(*) FROM u WHERE was IS DISTINCT FROM becomes GROUP BY 1`,
		now, float64(c.FullTop), c.DownAfter.Seconds(), c.QuietBelowPostsPerDay, int(c.QuietListInterval.Seconds()),
		c.On(), shallow, deep)
	if err != nil {
		return fmt.Errorf("light following: %w", err)
	}
	for rows.Next() {
		var to string
		var n int64
		if err := rows.Scan(&to, &n); err != nil {
			rows.Close()
			return err
		}
		metrics.FollowingChanges.WithLabelValues(to).Add(float64(n))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("light following: %w", err)
	}
	var full, light, unknown, important float64
	if err := l.DB.QueryRow(ctx, `SELECT count(*) FILTER (WHERE following = 'full'), count(*) FILTER (WHERE following = 'light'),
			count(*) FILTER (WHERE following IS NULL), count(*) FILTER (WHERE important)
		FROM account_schedule WHERE enabled`).Scan(&full, &light, &unknown, &important); err != nil {
		return err
	}
	metrics.AccountsByFollowing.WithLabelValues(FollowFull).Set(full)
	metrics.AccountsByFollowing.WithLabelValues(FollowLight).Set(light)
	metrics.AccountsByFollowing.WithLabelValues("unknown").Set(unknown)
	metrics.ImportantAccounts.Set(important)
	return nil
}

// scheduledWalks are the walks a finished job can stand for: every metrics
// walk, and a light account's daily one.
func scheduledWalks(cfg *config.Config) []config.MetricsWalk {
	out := cfg.TT.Freshness.MetricsWalks
	if cfg.TT.Light.On() {
		out = append(append([]config.MetricsWalk{}, out...), cfg.TT.Light.Walk())
	}
	return out
}

func nilIfZero(v int64) *int64 {
	if v == 0 {
		return nil
	}
	return &v
}
