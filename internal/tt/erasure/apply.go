package erasure

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Subject is one erasure to carry out: the subject's user id and author
// key, and its replacement.
type Subject struct {
	UserID int64
	Key    []byte
	Entry
	// Applied is when the request was first applied (nil: not yet).
	Applied *time.Time
}

// Counts are the rows an erasure changed, by "<table>.<action>"; actions
// are deleted, replaced and scheduled (a stored profile picture handed to
// the media sweeper, which deletes the file).
type Counts map[string]int64

func (c Counts) add(table, action string, n int64) {
	if n > 0 {
		c[table+"."+action] += n
	}
}

// Total is every row counted.
func (c Counts) Total() int64 {
	var n int64
	for _, v := range c {
		n += v
	}
	return n
}

// Changes are what an erasure changed that the contract topics must hear
// about: the posts and comments to send again, and the profile pictures
// whose content.media.v1 key gets a tombstone.
type Changes struct {
	Counts   Counts
	Posts    []int64 // post ids
	Comments []int64 // comment ids
	Avatars  []string
	// Follows is how many follow links name the stand-in (sent again on
	// content.follow.v1).
	Follows int64
	// Sounds are the subject's original sounds, their names and covers
	// cleared (sent again on content.audio.v1).
	Sounds []int64
	// Refs are the account references that named the subject (id:, sec:,
	// u:) and its nicknames (nick:).
	Refs []string
}

// mentionSQL rewrites a text_ranges array: a mention of the subject (by
// user id or author key) becomes the stand-in, with nothing else of them.
// @uid is the user id, @standin the stand-in, @key64 and @standkey64 the
// subject's and the stand-in's keys in base64 (protojson's form of bytes).
const mentionSQL = `(SELECT jsonb_agg(CASE WHEN e->'person'->>'user_id' = (@uid::bigint)::text OR e->'person'->>'author_key' = @key64
		THEN jsonb_set(e, '{person}', jsonb_build_object('author_key', @standkey64::text, 'user_id', (@standin::bigint)::text)) ELSE e END ORDER BY i)
	FROM jsonb_array_elements(text_ranges) WITH ORDINALITY AS t(e, i))`

// mentions matches a text_ranges array that mentions the subject.
const mentions = `(text_ranges @> jsonb_build_array(jsonb_build_object('person', jsonb_build_object('user_id', (@uid::bigint)::text)))
	OR text_ranges @> jsonb_build_array(jsonb_build_object('person', jsonb_build_object('author_key', @key64::text))))`

// step is one statement of an erasure; ids collects a RETURNING column.
type step struct {
	table, action, sql string
	ids                *[]int64
	media              *[]string
}

// Plan carries out an erasure in tx and returns what it changed. Record
// mode runs it and rolls back (the counts are exact and nothing changes);
// apply mode commits. Every statement is idempotent: run again, it finds
// nothing left to change.
func Plan(ctx context.Context, tx pgx.Tx, s Subject) (*Changes, error) {
	ch := &Changes{Counts: Counts{}}
	refs, err := subjectRefs(ctx, tx, s)
	if err != nil {
		return nil, err
	}
	nicks, err := tx.Query(ctx, `SELECT 'nick:' || n FROM (SELECT nickname FROM accounts WHERE user_id = $1
			UNION SELECT nickname FROM account_snapshots WHERE user_id = $1
			UNION SELECT nickname FROM people WHERE author_key = $2 OR user_id = $1) AS held(n) WHERE btrim(n) <> ''`, s.UserID, s.Key)
	if err != nil {
		return nil, fmt.Errorf("erasure: nicknames: %w", err)
	}
	named, err := pgx.CollectRows(nicks, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("erasure: nicknames: %w", err)
	}
	ch.Refs = append(append([]string{}, refs...), named...)
	b64 := base64.StdEncoding
	args := pgx.NamedArgs{"uid": s.UserID, "key": s.Key, "standin": s.StandIn, "standkey": s.StandInKey,
		"key64": b64.EncodeToString(s.Key), "standkey64": b64.EncodeToString(s.StandInKey), "refs": refs,
		"gates": []string{"account/" + accountID(s.UserID), "account_snapshot/" + accountID(s.UserID)},
		"acct":  accountID(s.UserID), "applied": s.Applied}
	// First, while the names to know the sounds by are still there.
	if err := run(ctx, tx, soundSteps(ch), args, ch.Counts); err != nil {
		return nil, err
	}
	var subjectPosts []int64
	steps := []step{
		// What describes the person, and tks's monitoring of the account
		// (labels and registrations go with the schedule rows).
		{"account_schedule", "deleted", `DELETE FROM account_schedule WHERE user_id = @uid OR account_ref = ANY(@refs)`, nil, nil},
		{"account_sources", "deleted", `DELETE FROM account_sources WHERE user_id = @uid OR account_ref = ANY(@refs)`, nil, nil},
		{"account_sources", "replaced", `UPDATE account_sources SET via = (@standin::bigint)::text WHERE via = (@uid::bigint)::text`, nil, nil},
		{"account_blocks", "deleted", `DELETE FROM account_blocks WHERE user_id = @uid OR account_ref = ANY(@refs)`, nil, nil},
		{"discovery_candidates", "deleted", `DELETE FROM discovery_candidates WHERE user_id = @uid OR account_ref = ANY(@refs)`, nil, nil},
		{"discovery_sightings", "deleted", `DELETE FROM discovery_sightings WHERE user_id = @uid
			OR sec_uid = ANY(SELECT substr(r, 5) FROM unnest(@refs::text[]) AS r WHERE r LIKE 'sec:%')
			OR lower(username) = ANY(SELECT substr(r, 3) FROM unnest(@refs::text[]) AS r WHERE r LIKE 'u:%')`, nil, nil},
		{"discovery_sightings", "replaced", `UPDATE discovery_sightings SET via_user_id = @standin WHERE via_user_id = @uid`, nil, nil},
		{"import_lines", "replaced", `UPDATE import_lines SET input = 'erased', account_ref = NULL WHERE account_ref = ANY(@refs)`, nil, nil},
		{"fb_candidates", "deleted", `DELETE FROM fb_candidates WHERE user_id = @uid`, nil, nil},
		{"xplat_seen_on", "deleted", `DELETE FROM xplat_seen_on WHERE user_id = @uid`, nil, nil},
		{"xplat_found", "deleted", `DELETE FROM xplat_found f WHERE user_id = @uid AND NOT EXISTS (
			SELECT 1 FROM xplat_seen_on s WHERE s.target_platform = f.target_platform AND s.ref = f.ref)`, nil, nil},
		{"xplat_found", "replaced", `UPDATE xplat_found f SET user_id = (SELECT min(s.user_id) FROM xplat_seen_on s
				WHERE s.target_platform = f.target_platform AND s.ref = f.ref),
			accounts = greatest(f.accounts - 1, 1), post_id = NULL
			WHERE user_id = @uid`, nil, nil},
		{"crawl_cursors", "deleted", `DELETE FROM crawl_cursors WHERE scope_type = 'account_list' AND scope_id = @uid`, nil, nil},
		{"follow_lists", "deleted", `DELETE FROM follow_lists WHERE user_id = @uid`, nil, nil},
		{"post_refresh", "deleted", `DELETE FROM post_refresh WHERE user_id = @uid`, nil, nil},
		{"accounts", "deleted", `DELETE FROM accounts WHERE user_id = @uid OR author_key = @key`, nil, nil},
		{"account_usernames", "deleted", `DELETE FROM account_usernames WHERE user_id = @uid`, nil, nil},
		{"account_snapshots", "deleted", `DELETE FROM account_snapshots WHERE user_id = @uid`, nil, nil},
		{"people", "deleted", `DELETE FROM people WHERE author_key = @key OR user_id = @uid`, nil, nil},
		{"content_state", "deleted", `DELETE FROM content_state WHERE id = ANY(@gates)`, nil, nil},
		// The follow links' gate rows that name the account (content.follow.v1).
		{"content_state", "deleted", `DELETE FROM content_state WHERE starts_with(id, 'follow/' || @acct::text || '/')
			OR (starts_with(id, 'follow/') AND right(id, length(@acct::text) + 1) = '/' || @acct::text)`, nil, nil},
		// Profile pictures, the account's and the commenter avatars: a row
		// without a file goes now; a stored file goes to the sweeper (due
		// now), its row stripped of the source and keyed by the stand-in
		// until the sweeper deletes it, and a later pass removes the row.
		{"media", "deleted", `DELETE FROM media WHERE kind = 'avatar' AND (user_id = @uid OR author_key = @key OR author_key = @standkey)
			AND status NOT IN ('stored', 'ready') RETURNING media_id::text`, nil, &ch.Avatars},
		{"media", "scheduled", `UPDATE media SET user_id = NULL, author_key = @standkey, source_url = NULL, source_expires_at = NULL,
				status = 'ready', delete_after = least(coalesce(delete_after, now()), now())
			WHERE kind = 'avatar' AND (user_id = @uid OR author_key = @key OR (author_key = @standkey AND delete_after > now()))
			AND status IN ('stored', 'ready') RETURNING media_id::text`, nil, &ch.Avatars},
		// Content stays, under the stand-in.
		{"posts", "replaced", `UPDATE posts SET user_id = @standin WHERE user_id = @uid`, nil, nil},
		{"post_index", "replaced", `UPDATE post_index SET user_id = @standin WHERE user_id = @uid`, nil, nil},
		{"post_index", "read", `SELECT post_id FROM post_index WHERE user_id = @standin`, &subjectPosts, nil},
	}
	if err := run(ctx, tx, steps, args, ch.Counts); err != nil {
		return nil, err
	}
	args["posts"] = subjectPosts
	var mentioning, commentsMentioning, commentsBy []int64
	steps = []step{
		{"post_metrics", "replaced", `UPDATE post_metrics SET user_id = @standin WHERE post_id = ANY(@posts) AND user_id = @uid`, nil, nil},
		{"post_subtitles", "replaced", `UPDATE post_subtitles SET user_id = @standin WHERE user_id = @uid`, nil, nil},
		{"comments", "replaced", `UPDATE comments SET user_id = @standin WHERE post_id = ANY(@posts) AND user_id = @uid`, nil, nil},
		{"comments", "replaced", `UPDATE comments SET author_key = @standkey, author_user_id = @standin WHERE author_key = @key
			RETURNING comment_id`, &commentsBy, nil},
		{"comments", "replaced", `UPDATE comments SET text_ranges = ` + mentionSQL + ` WHERE ` + mentions + `
			RETURNING comment_id`, &commentsMentioning, nil},
		{"posts", "replaced", `UPDATE posts p SET text_ranges = ` + mentionSQL + `
			FROM post_index i, post_mentions m
			WHERE m.author_key = @key AND i.post_id = m.post_id AND p.created_at = i.created_at AND p.post_id = i.post_id
			  AND ` + strings.ReplaceAll(mentions, "text_ranges", "p.text_ranges") + `
			RETURNING p.post_id`, &mentioning, nil},
		{"post_mentions", "replaced", `UPDATE post_mentions SET author_key = @standkey, user_id = @standin WHERE author_key = @key`, nil, nil},
		{"media", "replaced", `UPDATE media SET user_id = @standin WHERE user_id = @uid AND kind <> 'avatar'`, nil, nil},
		{"media", "replaced", `UPDATE media SET author_key = @standkey WHERE author_key = @key AND kind <> 'avatar'`, nil, nil},
		{"reposts", "replaced", `UPDATE reposts SET user_id = @standin WHERE user_id = @uid`, nil, nil},
		{"reposts", "replaced", `UPDATE reposts SET author_user_id = @standin WHERE author_user_id = @uid`, nil, nil},
		{"follows", "replaced", `UPDATE follows SET user_id = @standin WHERE user_id = @uid`, nil, nil},
		{"follows", "replaced", `UPDATE follows SET person_user_id = @standin, author_key = @standkey, person_private = NULL,
			person_videos = NULL, person_followers = NULL, person_following = NULL WHERE person_user_id = @uid`, nil, nil},
		{"discovery_targets", "replaced", `UPDATE discovery_targets SET post_user_id = @standin WHERE post_user_id = @uid`, nil, nil},
		{"topic_reads", "replaced", `UPDATE topic_reads SET user_id = @standin WHERE user_id = @uid`, nil, nil},
		{"jobs", "replaced", `UPDATE jobs SET user_id = @standin, account_ref = 'id:' || (@standin::bigint)::text
			WHERE user_id = @uid OR account_ref = ANY(@refs)`, nil, nil},
	}
	if err := run(ctx, tx, steps, args, ch.Counts); err != nil {
		return nil, err
	}
	// What goes out again: the subject's posts, the posts mentioning
	// them, every comment on those posts or by them, and the comments
	// mentioning them. The sets are read by the stand-in, so a replay sends
	// the same (the change gate holds back what was already sent).
	var replaced []int64
	if err := collect(ctx, tx, &replaced, `SELECT post_id FROM post_mentions WHERE author_key = $1`, s.StandInKey); err != nil {
		return nil, err
	}
	ch.Posts = uniq(append(append(append([]int64{}, subjectPosts...), mentioning...), replaced...))
	var onPosts []int64
	if err := collect(ctx, tx, &onPosts, `SELECT comment_id FROM comments WHERE post_id = ANY($1)`, subjectPosts); err != nil {
		return nil, err
	}
	var byStandIn []int64
	if err := collect(ctx, tx, &byStandIn, `SELECT comment_id FROM comments WHERE author_key = $1`, s.StandInKey); err != nil {
		return nil, err
	}
	ch.Comments = uniq(append(append(append(onPosts, byStandIn...), commentsBy...), commentsMentioning...))
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM follows WHERE user_id = $1 OR person_user_id = $1`, s.StandIn).
		Scan(&ch.Follows); err != nil {
		return nil, fmt.Errorf("erasure: follows: %w", err)
	}
	return ch, nil
}

func run(ctx context.Context, tx pgx.Tx, steps []step, args pgx.NamedArgs, c Counts) error {
	for _, st := range steps {
		n, err := exec(ctx, tx, st, args)
		if err != nil {
			return fmt.Errorf("erasure: %s %s: %w", st.table, st.action, err)
		}
		if st.action != "read" {
			c.add(st.table, st.action, n)
		}
	}
	return nil
}

// exec runs one step.
func exec(ctx context.Context, tx pgx.Tx, st step, args pgx.NamedArgs) (int64, error) {
	if st.ids == nil && st.media == nil {
		tag, err := tx.Exec(ctx, st.sql, args)
		return tag.RowsAffected(), err
	}
	rows, err := tx.Query(ctx, st.sql, args)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var n int64
	for rows.Next() {
		n++
		if st.ids != nil {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return n, err
			}
			*st.ids = append(*st.ids, id)
		} else {
			var id string
			if err := rows.Scan(&id); err != nil {
				return n, err
			}
			*st.media = append(*st.media, id)
		}
	}
	return n, rows.Err()
}

// subjectRefs are the account references that name the subject: by id,
// and by the secUid and usernames schema tt knows for it.
func subjectRefs(ctx context.Context, tx pgx.Tx, s Subject) ([]string, error) {
	refs := []string{"id:" + strconv.FormatInt(s.UserID, 10)}
	rows, err := tx.Query(ctx, `
		SELECT 'sec:' || sec_uid FROM accounts WHERE user_id = $1 AND sec_uid <> ''
		UNION SELECT 'u:' || lower(username) FROM accounts WHERE user_id = $1 AND username IS NOT NULL
		UNION SELECT 'u:' || lower(username) FROM account_usernames WHERE user_id = $1
		UNION SELECT 'sec:' || sec_uid FROM people WHERE (author_key = $2 OR user_id = $1) AND sec_uid IS NOT NULL
		UNION SELECT 'u:' || lower(username) FROM people WHERE (author_key = $2 OR user_id = $1) AND username IS NOT NULL
		UNION SELECT account_ref FROM account_schedule WHERE user_id = $1
		UNION SELECT account_ref FROM discovery_candidates WHERE user_id = $1`, s.UserID, s.Key)
	if err != nil {
		return nil, fmt.Errorf("erasure: refs: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return nil, err
		}
		refs = append(refs, r)
	}
	return refs, rows.Err()
}

func collect(ctx context.Context, tx pgx.Tx, out *[]int64, sql string, args ...any) error {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("erasure: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	*out = append(*out, ids...)
	return err
}

func uniq(ids []int64) []int64 {
	seen := map[int64]bool{}
	out := ids[:0:0]
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

func accountID(userID int64) string { return accountPrefix + strconv.FormatInt(userID, 10) }
