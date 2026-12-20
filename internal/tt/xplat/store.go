package xplat

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Where a found account was named (xplat_found.source; the contract's
// Source PROFILE_LINK and LINK_IN_CONTENT).
const (
	InProfile = "profile_link"
	InContent = "link_in_content"
)

// Source is the discovery source that switches the outgoing hand-off
// (tt.discovery.sources.xplat); Handoff switches the incoming one.
const (
	Source  = "xplat"
	Handoff = "handoff"
)

// Record stores the refs one TikTok account named (in its bio, or in the
// caption of postID). A ref seen on a TikTok account that had not named it
// before is marked changed, and takes that account's source and post as
// its latest evidence, so the publisher sends it again with the new count;
// a repeat on the same account only counts a sighting.
func Record(ctx context.Context, tx pgx.Tx, refs []Ref, source string, userID int64, postID *int64, at time.Time) error {
	for _, r := range refs {
		var handle *string
		if r.Handle != "" {
			handle = &r.Handle
		}
		tag, err := tx.Exec(ctx, `INSERT INTO xplat_seen_on (target_platform, ref, user_id) VALUES ($1, $2, $3)
			ON CONFLICT DO NOTHING`, r.Platform, r.Key, userID)
		if err != nil {
			return err
		}
		newAccount := tag.RowsAffected() == 1
		if _, err := tx.Exec(ctx, `INSERT INTO xplat_found (target_platform, ref, handle, url, source, user_id, post_id,
				first_seen_at, last_seen_at, changed_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $8)
			ON CONFLICT (target_platform, ref) DO UPDATE SET
				sightings = xplat_found.sightings + 1,
				last_seen_at = greatest(xplat_found.last_seen_at, EXCLUDED.last_seen_at),
				handle = coalesce(xplat_found.handle, EXCLUDED.handle),
				accounts = xplat_found.accounts + CASE WHEN $9 THEN 1 ELSE 0 END,
				user_id = CASE WHEN $9 THEN EXCLUDED.user_id ELSE xplat_found.user_id END,
				source = CASE WHEN $9 THEN EXCLUDED.source ELSE xplat_found.source END,
				post_id = CASE WHEN $9 THEN EXCLUDED.post_id ELSE xplat_found.post_id END,
				changed_at = CASE WHEN $9 THEN greatest(xplat_found.changed_at, EXCLUDED.changed_at) ELSE xplat_found.changed_at END`,
			r.Platform, r.Key, handle, r.URL, source, userID, postID, at, newAccount); err != nil {
			return err
		}
	}
	return nil
}
