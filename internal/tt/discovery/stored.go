package discovery

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// StoredMentions is what MentionsFromStored found, as counts only.
type StoredMentions struct {
	DryRun bool `json:"dry_run"`
	// Accounts: monitored accounts whose captions name someone; People: the
	// different people named; Known: those of them monitored already.
	Accounts int64 `json:"accounts"`
	People   int64 `json:"people"`
	Known    int64 `json:"people_monitored_already"`
	// ByAccounts: people by how many monitored accounts name them. From
	// tt.discovery.score.audience_strong (10) on, that alone passes the
	// Iraq score.
	ByTwo int64 `json:"named_by_2_or_more"`
	ByTen int64 `json:"named_by_10_or_more"`
	// Recorded: sightings added for the leader to count.
	Recorded int64 `json:"recorded"`
}

// storedMentions are the people monitored accounts name in the captions of
// their stored posts, one row per post and person, without those recorded
// already (the persister records a post's when it first writes it, but only
// while the source is on).
const storedMentions = `m AS (
	SELECT p.user_id AS via, p.post_id, p.last_seen_at AS at, x.user_id, x.sec_uid, x.username
	FROM posts p JOIN (SELECT DISTINCT user_id FROM account_schedule WHERE enabled AND user_id IS NOT NULL) s ON s.user_id = p.user_id
	CROSS JOIN LATERAL (
		SELECT DISTINCT ON (user_id) (r->'person'->>'user_id')::bigint AS user_id, nullif(r->'person'->>'sec_uid', '') AS sec_uid,
			nullif(r->'person'->>'username', '') AS username
		FROM jsonb_array_elements(p.text_ranges) r
		WHERE r->>'type' = 'mention' AND r->'person'->>'user_id' ~ '^[1-9][0-9]*$') x
	WHERE p.text_ranges @> '[{"type": "mention"}]' AND x.user_id <> p.user_id
	  AND NOT EXISTS (SELECT 1 FROM discovery_sightings d WHERE d.user_id = x.user_id AND d.how = 'mention'
		AND d.found_in = 'caption' AND d.post_id = p.post_id))`

// MentionsFromStored records the mentions in posts stored while discovery
// was off (2026-12-29: a year of posts of 3,226 accounts), as the persister
// would have. It asks TikTok nothing; each new person then takes the usual
// entry check. Running it again adds nothing.
func MentionsFromStored(ctx context.Context, db *pgxpool.Pool, dry bool) (StoredMentions, error) {
	res := StoredMentions{DryRun: dry}
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `WITH `+storedMentions+`,
			people AS (SELECT user_id, count(DISTINCT via) AS n FROM m GROUP BY user_id)
			SELECT (SELECT count(DISTINCT via) FROM m), count(*),
				count(*) FILTER (WHERE EXISTS (SELECT 1 FROM account_schedule s WHERE s.enabled AND s.user_id = people.user_id)),
				count(*) FILTER (WHERE n >= 2), count(*) FILTER (WHERE n >= 10) FROM people`).
			Scan(&res.Accounts, &res.People, &res.Known, &res.ByTwo, &res.ByTen); err != nil {
			return err
		}
		if dry {
			return nil
		}
		tag, err := tx.Exec(ctx, `WITH `+storedMentions+`
			INSERT INTO discovery_sightings (how, found_in, via_user_id, user_id, sec_uid, username, post_id, seen_at)
			SELECT 'mention', 'caption', via, user_id, sec_uid, username, post_id, at FROM m ORDER BY at`)
		res.Recorded = tag.RowsAffected()
		return err
	})
	if err != nil {
		return res, fmt.Errorf("discovery: stored mentions: %w", err)
	}
	return res, nil
}
