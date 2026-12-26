package scheduler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/checkpoint"
)

// RecheckOptions say which posts to read again.
type RecheckOptions struct {
	MinComments int64   // TikTok's count at least this
	Below       float64 // less than this share of it stored
	PerAccount  int     // at most this many posts of an account (0: all)
	Max         int     // at most this many posts (0: all)
	DryRun      bool    // count only
	// Walks are tt.freshness.metrics_walks: the deepest becomes due.
	Walks []config.MetricsWalk
}

// RecheckResult is what a recheck chose, as counts only.
type RecheckResult struct {
	DryRun   bool  `json:"dry_run"`
	Posts    int   `json:"posts"`
	Accounts int64 `json:"accounts"`
	Reported int64 `json:"comments_reported"`
	Stored   int64 `json:"comments_stored"`
	// Due: accounts whose year's walk is due again; it reads the posts.
	Due int64 `json:"accounts_due_again"`
}

// RecheckShort has posts read again whose comments count as read to the end
// though far fewer are stored than TikTok counts: a normal check skips them
// until their count rises. Each post gets the mark that makes its next pass
// whole, and its account's year's metrics walk becomes due, so the
// account's next check reads them. The choice is in a fixed mixed order: a
// limited run is a sample. Running it again is harmless.
func RecheckShort(ctx context.Context, db *pgxpool.Pool, ckpt *checkpoint.Store, o RecheckOptions) (RecheckResult, error) {
	res := RecheckResult{DryRun: o.DryRun}
	deepest, ok := DueWalk(o.Walks, nil, time.Now())
	if !ok {
		return res, errors.New("recheck: no metrics walk is set (tt.freshness.metrics_walks): nothing would read the posts")
	}
	rows, err := db.Query(ctx, `
		WITH short AS (
			SELECT p.post_id, p.user_id, p.comment_count, x.stored,
				row_number() OVER (PARTITION BY p.user_id ORDER BY md5(p.post_id::text)) AS n
			FROM posts p JOIN account_schedule s ON s.user_id = p.user_id JOIN accounts a ON a.user_id = p.user_id
			CROSS JOIN LATERAL (SELECT count(*) AS stored FROM comments c
				WHERE c.post_created_at = p.created_at AND c.post_id = p.post_id) x
			WHERE s.enabled AND s.admitted_at IS NOT NULL AND a.status = 'active' AND p.status = 'visible'
			  AND p.comments_state = 'complete' AND NOT coalesce(p.comments_disabled, false)
			  AND p.comment_count >= $1 AND p.created_at > now() - make_interval(secs => $5::float8)
			  AND x.stored < $2::float8 * p.comment_count)
		SELECT post_id, user_id, comment_count, stored FROM short WHERE $3 = 0 OR n <= $3
		ORDER BY md5(user_id::text), n LIMIT nullif($4, 0)`, max(o.MinComments, 1), o.Below, o.PerAccount, o.Max,
		(deepest.Back - 5*24*time.Hour).Seconds())
	if err != nil {
		return res, fmt.Errorf("recheck: %w", err)
	}
	var posts, users []int64
	seen := map[int64]bool{}
	for rows.Next() {
		var post, user, reported, stored int64
		if err := rows.Scan(&post, &user, &reported, &stored); err != nil {
			rows.Close()
			return res, fmt.Errorf("recheck: %w", err)
		}
		posts = append(posts, post)
		if !seen[user] {
			seen[user] = true
			users = append(users, user)
		}
		res.Reported += reported
		res.Stored += stored
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return res, fmt.Errorf("recheck: %w", err)
	}
	res.Posts, res.Accounts = len(posts), int64(len(users))
	if o.DryRun || len(posts) == 0 {
		return res, nil
	}
	// The marks first: a walk that starts in between already sees them.
	for _, p := range posts {
		if err := ckpt.MarkIncomplete(ctx, p); err != nil {
			return res, fmt.Errorf("recheck: mark: %w", err)
		}
	}
	tag, err := db.Exec(ctx, `UPDATE account_schedule SET walks = walks - $2::text WHERE user_id = ANY($1)`, users, WalkKey(deepest))
	if err != nil {
		return res, fmt.Errorf("recheck: %w", err)
	}
	res.Due = tag.RowsAffected()
	return res, nil
}
