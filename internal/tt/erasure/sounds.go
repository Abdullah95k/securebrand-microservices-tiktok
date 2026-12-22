package erasure

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
)

// Original sounds are named after their maker ("original sound - <name>"),
// often with the maker's picture as cover. TikTok's posts do not say which
// account made one, so an erasure clears the sounds that are certainly the
// subject's: original, used by the subject's own post, and either named as
// the subject was, or first seen after the erasure was applied (by then no
// name is held to compare; less ten minutes, for one read just before and
// stored after). One cleared too often does no harm.

// ownSounds finds those sounds. It runs before the names are deleted.
const ownSounds = `WITH names AS (
		SELECT lower(btrim(n)) AS n FROM (
			SELECT username FROM accounts WHERE user_id = @uid UNION SELECT nickname FROM accounts WHERE user_id = @uid
			UNION SELECT username FROM account_usernames WHERE user_id = @uid
			UNION SELECT username FROM account_snapshots WHERE user_id = @uid UNION SELECT nickname FROM account_snapshots WHERE user_id = @uid
			UNION SELECT username FROM people WHERE author_key = @key OR user_id = @uid
			UNION SELECT nickname FROM people WHERE author_key = @key OR user_id = @uid
		) AS held(n) WHERE btrim(n) <> ''
	)
	INSERT INTO cleared_sounds (music_id, stand_in_user_id)
	SELECT DISTINCT m.music_id, @standin::bigint
	FROM post_index i JOIN posts p ON p.created_at = i.created_at AND p.post_id = i.post_id JOIN music m ON m.music_id = p.music_id
	WHERE i.user_id IN (@uid, @standin) AND m.original
	  AND (lower(btrim(m.author_name)) IN (SELECT n FROM names) OR m.first_seen_at >= @applied::timestamptz - interval '10 minutes')
	ON CONFLICT DO NOTHING`

// soundSteps clear them: the row's name, title, album and cover, and the
// cover's file as a profile picture's.
func soundSteps(ch *Changes) []step {
	const theirs = `(SELECT c.music_id FROM cleared_sounds c JOIN music o ON o.music_id = c.music_id
		WHERE c.stand_in_user_id = @standin AND o.original IS NOT FALSE)`
	return []step{
		{"cleared_sounds", "read", ownSounds, nil, nil},
		{"music", "replaced", `UPDATE music SET title = NULL, author_name = NULL, album = NULL, cover_media_id = NULL, content_hash = NULL
			WHERE music_id IN ` + theirs + ` AND (title IS NOT NULL OR author_name IS NOT NULL OR album IS NOT NULL OR cover_media_id IS NOT NULL)`, nil, nil},
		{"media", "deleted", `DELETE FROM media WHERE kind = 'music_cover' AND music_id IN ` + theirs + `
			AND status NOT IN ('stored', 'ready') RETURNING media_id::text`, nil, &ch.Avatars},
		{"media", "scheduled", `UPDATE media SET source_url = NULL, source_expires_at = NULL, status = 'ready',
				delete_after = least(coalesce(delete_after, now()), now())
			WHERE kind = 'music_cover' AND music_id IN ` + theirs + ` AND status IN ('stored', 'ready')
			  AND (status = 'stored' OR source_url IS NOT NULL OR delete_after IS NULL OR delete_after > now())
			RETURNING media_id::text`, nil, &ch.Avatars},
		{"cleared_sounds", "read", `SELECT music_id FROM music WHERE music_id IN ` + theirs, &ch.Sounds, nil},
	}
}

// LoadSounds rebuilds stored sounds as tt.music.v1 records.
func LoadSounds(ctx context.Context, db *pgxpool.Pool, ids []int64, at time.Time) ([]proto.Message, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := db.Query(ctx, `SELECT music_id, coalesce(title, ''), coalesce(author_name, ''), original, coalesce(duration_ms, 0),
			coalesce(album, ''), coalesce(cover_media_id::text, ''), copyrighted, commerce
		FROM music WHERE music_id = ANY($1) ORDER BY music_id`, ids)
	if err != nil {
		return nil, fmt.Errorf("erasure: load sounds: %w", err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (proto.Message, error) {
		m := &ttv1.Music{Obs: observation(at)}
		return m, r.Scan(&m.MusicId, &m.Title, &m.AuthorName, &m.Original, &m.DurationMs, &m.Album, &m.CoverMediaId, &m.Copyrighted, &m.Commerce)
	})
}

// clearSounds keeps cleared sounds' names and covers out of a batch, and
// clears the original sounds a batch brings first with an erased account's
// post: theirs, under a name no longer held.
func (s *Suppressor) clearSounds(ctx context.Context, msgs []proto.Message, m matches) ([]proto.Message, error) {
	var ids, theirs, standIns []int64
	licensed := map[int64]bool{}
	for _, msg := range msgs {
		switch x := msg.(type) {
		case *ttv1.Music:
			ids = append(ids, x.MusicId)
			licensed[x.MusicId] = x.Original != nil && !*x.Original
		case *ttv1.Media:
			if x.Kind == ttv1.MediaKind_MEDIA_KIND_MUSIC_COVER {
				ids = append(ids, x.GetMusicId())
			}
		}
	}
	for _, msg := range msgs {
		if p, ok := msg.(*ttv1.Post); ok && p.GetMusicId() != 0 && !licensed[p.GetMusicId()] {
			if e, ok := m.user(p.UserId); ok {
				theirs, standIns = append(theirs, p.GetMusicId()), append(standIns, e.StandIn)
			}
		}
	}
	if len(ids)+len(theirs) == 0 {
		return msgs, nil
	}
	if len(theirs) > 0 {
		// Known before the erasure: the erasure itself decided about it.
		if _, err := s.DB.Exec(ctx, `INSERT INTO cleared_sounds (music_id, stand_in_user_id)
			SELECT DISTINCT ON (t.id) t.id, t.standin FROM unnest($1::bigint[], $2::bigint[]) AS t(id, standin)
			JOIN erasures e ON e.stand_in_user_id = t.standin
			WHERE NOT EXISTS (SELECT 1 FROM music m WHERE m.music_id = t.id AND (m.original IS FALSE OR m.first_seen_at < e.applied_at - interval '10 minutes'))
			ON CONFLICT DO NOTHING`, theirs, standIns); err != nil {
			return nil, fmt.Errorf("erasure: sounds: %w", err)
		}
	}
	rows, err := s.DB.Query(ctx, `SELECT c.music_id, coalesce(m.author_name, m.title, '') <> '' FROM cleared_sounds c LEFT JOIN music m USING (music_id)
		WHERE c.music_id = ANY($1) AND m.original IS NOT FALSE`, append(ids, theirs...))
	if err != nil {
		return nil, fmt.Errorf("erasure: sounds: %w", err)
	}
	cleared := map[int64]bool{}
	var stored []int64 // with the name still on the row
	for rows.Next() {
		var id int64
		var named bool
		if err := rows.Scan(&id, &named); err != nil {
			rows.Close()
			return nil, err
		}
		if cleared[id] = true; named {
			stored = append(stored, id)
		}
	}
	if err := rows.Err(); err != nil || len(cleared) == 0 {
		return msgs, err
	}
	out := msgs[:0:0]
	for _, msg := range msgs {
		switch x := msg.(type) {
		case *ttv1.Music:
			if cleared[x.MusicId] && !licensed[x.MusicId] {
				blank(x)
			}
		case *ttv1.Media:
			if x.Kind == ttv1.MediaKind_MEDIA_KIND_MUSIC_COVER && cleared[x.GetMusicId()] && !licensed[x.GetMusicId()] {
				continue
			}
		}
		out = append(out, msg)
	}
	// A sound stored just before its post came: written and sent again blank.
	again, err := LoadSounds(ctx, s.DB, stored, time.Now())
	if err != nil {
		return nil, err
	}
	for _, a := range again {
		x := a.(*ttv1.Music)
		blank(x)
		x.Obs.ContentHash = []byte("erased")
		out = append(out, x)
	}
	return out, nil
}

func blank(m *ttv1.Music) { m.Title, m.AuthorName, m.Album, m.CoverMediaId = "", "", "", "" }
