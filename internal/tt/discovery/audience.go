package discovery

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Orders in which qualified candidates are added (tt.discovery.order).
const (
	// OrderScore adds the best Iraq score first.
	OrderScore = "score"
	// OrderAudience adds those with Iraqi evidence of their own first, and
	// among them the largest audience. An account that passes only because
	// many monitored ones name or follow it may be known the world over:
	// by size alone those would all come first.
	OrderAudience = "audience"
)

// audienceWindow is how far back an account's audience is measured.
const audienceWindow = 30 * 24 * time.Hour

// audience is how many comments and views a day an account's posts of the
// last 30 days got, as the posts read show them (the newest limit ones).
// When those don't reach back 30 days, the days are those they cover, at
// least one.
func audience(posts []PostFacts, limit int, now time.Time) (comments, views float64) {
	since := now.Add(-audienceWindow)
	var oldest time.Time
	n := 0
	for _, p := range posts {
		if p.At.Before(since) {
			continue
		}
		n++
		comments, views = comments+float64(p.Comments), views+float64(p.Views)
		if oldest.IsZero() || p.At.Before(oldest) {
			oldest = p.At
		}
	}
	days := audienceWindow.Hours() / 24
	if n > 0 && n == len(posts) && n >= limit {
		days = max(now.Sub(oldest).Hours()/24, 1)
	}
	return comments / days, views / days
}

// ownEvidence is true of a candidate with a strong sign of Iraq in its own
// account or posts, not only in who names or follows it.
const ownEvidence = `(evidence @> '{"evidence": [{"signal": "text_place"}]}' OR evidence @> '{"evidence": [{"signal": "phone"}]}'
	OR evidence @> '{"evidence": [{"signal": "iq_link"}]}' OR evidence @> '{"evidence": [{"signal": "posts_in_iraq"}]}'
	OR evidence @> '{"evidence": [{"signal": "caption_places", "strength": "strong"}]}')`

// own is ownEvidence of a result.
func (r Result) own() bool {
	for _, e := range r.Evidence {
		switch e.Signal {
		case SignalTextPlace, SignalPhone, SignalIQLink, SignalPostsInIraq:
			return true
		case SignalCaptionPlaces:
			if e.Strength == Strong {
				return true
			}
		}
	}
	return false
}

// admitOrder is the ORDER BY of qualified candidates.
func (d *Discoverer) admitOrder() string {
	if d.Cfg.TT.Discovery.Order == OrderAudience {
		return `coalesce(` + ownEvidence + `, false) DESC, comments_per_day DESC NULLS LAST, views_per_day DESC NULLS LAST,
			score DESC NULLS LAST, first_seen_at, account_ref`
	}
	return `score DESC NULLS LAST, first_seen_at, account_ref`
}

// audienceBatch is how many qualified candidates' audiences measure works
// out at a time.
const audienceBatch = 1000

// measure works out the audience of the qualified candidates checked before
// it was kept, from their stored posts.
func (d *Discoverer) measure(ctx context.Context) error {
	for {
		rows, err := d.DB.Query(ctx, `SELECT account_ref, coalesce(user_id, 0) FROM discovery_candidates
			WHERE state = 'qualified' AND comments_per_day IS NULL LIMIT $1`, audienceBatch)
		if err != nil {
			return fmt.Errorf("discovery: audience: %w", err)
		}
		type cand struct {
			Ref  string
			User int64
		}
		cs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[cand])
		if err != nil {
			return fmt.Errorf("discovery: audience: %w", err)
		}
		b := &pgx.Batch{}
		for _, c := range cs {
			posts, _, err := recentPosts(ctx, d.DB, c.User, d.Cfg.TT.Discovery.Entry.Posts)
			if err != nil {
				return fmt.Errorf("discovery: audience: %w", err)
			}
			comments, views := audience(posts, d.Cfg.TT.Discovery.Entry.Posts, d.now())
			b.Queue(`UPDATE discovery_candidates SET comments_per_day = $2, views_per_day = $3 WHERE account_ref = $1`, c.Ref, comments, views)
		}
		if err := d.DB.SendBatch(ctx, b).Close(); err != nil {
			return fmt.Errorf("discovery: audience: %w", err)
		}
		if len(cs) < audienceBatch {
			return nil
		}
	}
}
