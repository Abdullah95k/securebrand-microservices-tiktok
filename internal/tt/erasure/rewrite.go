package erasure

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
)

// Suppressor gives erased accounts' later records their replacement (tt.erasure.mode
// apply): the persister runs every batch through Rewrite before it writes,
// and the media downloader asks Media before it stores a file. DB is
// schema tt's pool; Secret tks's author key secret (privacy.author_hmac_key).
type Suppressor struct {
	DB     *pgxpool.Pool
	Secret []byte
}

// lookup returns the erased accounts among keys, by subject key.
func (s *Suppressor) lookup(ctx context.Context, keys [][]byte) (map[string]Entry, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	rows, err := s.DB.Query(ctx, `SELECT subject_key, replacement_id, stand_in_user_id, stand_in_key
		FROM erasures WHERE subject_key = ANY($1) AND applied_at IS NOT NULL`, keys)
	if err != nil {
		return nil, fmt.Errorf("erasure: lookup: %w", err)
	}
	defer rows.Close()
	out := map[string]Entry{}
	for rows.Next() {
		var k []byte
		var e Entry
		if err := rows.Scan(&k, &e.ReplacementID, &e.StandIn, &e.StandInKey); err != nil {
			return nil, err
		}
		content.RegisterErased(e.StandIn, e.ReplacementID)
		out[string(k)] = e
	}
	return out, rows.Err()
}

// subjects collects the people a batch names: user ids (keyed under the
// secret) and the author keys records carry.
type subjects struct {
	secret []byte
	keys   map[string][]byte
	ids    map[int64][]byte
}

func (s *subjects) id(id int64) {
	if id <= 0 {
		return
	}
	if _, ok := s.ids[id]; ok {
		return
	}
	k := emit.AuthorKey(s.secret, id)
	s.ids[id] = k
	s.keys[string(k)] = k
}

func (s *subjects) key(k []byte) {
	if len(k) > 0 {
		s.keys[string(k)] = k
	}
}

func (s *subjects) person(p *ttv1.Person) {
	if p == nil {
		return
	}
	s.key(p.AuthorKey)
	if p.UserId != nil {
		s.id(*p.UserId)
	}
}

func (s *subjects) ranges(rs []*ttv1.TextRange) {
	for _, r := range rs {
		s.person(r.Person)
	}
}

// matches maps what a batch names to the erased accounts among it.
type matches struct {
	byKey map[string]Entry
	byID  map[int64]Entry
}

func (m matches) empty() bool { return len(m.byKey) == 0 }

func (m matches) user(id int64) (Entry, bool) {
	e, ok := m.byID[id]
	return e, ok
}

func (m matches) personEntry(p *ttv1.Person) (Entry, bool) {
	if p == nil {
		return Entry{}, false
	}
	if p.UserId != nil {
		if e, ok := m.byID[*p.UserId]; ok {
			return e, true
		}
	}
	e, ok := m.byKey[string(p.AuthorKey)]
	return e, ok && len(p.AuthorKey) > 0
}

// person replaces an erased person with the stand-in, keeping nothing that
// describes them.
func (m matches) person(p *ttv1.Person) bool {
	e, ok := m.personEntry(p)
	if !ok {
		return false
	}
	standIn := e.StandIn
	*p = ttv1.Person{AuthorKey: e.StandInKey, UserId: &standIn}
	return true
}

func (m matches) ranges(rs []*ttv1.TextRange) bool {
	changed := false
	for _, r := range rs {
		if m.person(r.Person) {
			changed = true
		}
	}
	return changed
}

func (s *Suppressor) find(ctx context.Context, msgs []proto.Message) (matches, error) {
	sub := &subjects{secret: s.Secret, keys: map[string][]byte{}, ids: map[int64][]byte{}}
	for _, m := range msgs {
		switch m := m.(type) {
		case *ttv1.Account:
			sub.id(m.UserId)
			sub.key(m.AuthorKey)
		case *ttv1.Post:
			sub.id(m.UserId)
			sub.ranges(m.TextRanges)
		case *ttv1.PostMetrics:
			sub.id(m.UserId)
		case *ttv1.Comment:
			sub.id(m.UserId)
			sub.person(m.Author)
			sub.ranges(m.TextRanges)
		case *ttv1.Media:
			sub.id(m.UserId)
			sub.key(m.AuthorKey)
		case *ttv1.Follow:
			sub.id(m.UserId)
			sub.person(m.Person)
		case *ttv1.PostSubtitles:
			sub.id(m.UserId)
		}
	}
	keys := make([][]byte, 0, len(sub.keys))
	for _, k := range sub.keys {
		keys = append(keys, k)
	}
	byKey, err := s.lookup(ctx, keys)
	if err != nil || len(byKey) == 0 {
		return matches{}, err
	}
	byID := map[int64]Entry{}
	for id, k := range sub.ids {
		if e, ok := byKey[string(k)]; ok {
			byID[id] = e
		}
	}
	return matches{byKey: byKey, byID: byID}, nil
}

// Rewrite returns the batch with erased accounts' records rewritten: their
// account records and profile pictures dropped, their user id and author
// key replaced by the stand-in's wherever a post, comment, mention,
// metric, follow link, subtitle or media file names them, and the
// personal fields beside them cleared. Records naming no erased account
// pass unchanged.
func (s *Suppressor) Rewrite(ctx context.Context, msgs []proto.Message) ([]proto.Message, error) {
	if s == nil || len(msgs) == 0 {
		return msgs, nil
	}
	m, err := s.find(ctx, msgs)
	if err != nil {
		return msgs, err
	}
	if msgs, err = s.clearSounds(ctx, msgs, m); err != nil || m.empty() {
		return msgs, err
	}
	out := msgs[:0]
	for _, msg := range msgs {
		keep, changed := m.rewrite(msg)
		switch {
		case !keep:
			metrics.ErasureSuppressed.WithLabelValues(kind(msg), "dropped").Inc()
			continue
		case changed:
			metrics.ErasureSuppressed.WithLabelValues(kind(msg), "rewritten").Inc()
		}
		out = append(out, msg)
	}
	return out, nil
}

// rewrite rewrites one record in place; keep is false for a record that
// only describes an erased person.
func (m matches) rewrite(msg proto.Message) (keep, changed bool) {
	swap := func(id *int64) {
		if e, ok := m.user(*id); ok {
			*id, changed = e.StandIn, true
		}
	}
	switch x := msg.(type) {
	case *ttv1.Account:
		if _, ok := m.user(x.UserId); ok {
			return false, true
		}
		if _, ok := m.byKey[string(x.AuthorKey)]; ok && len(x.AuthorKey) > 0 {
			return false, true
		}
	case *ttv1.Post:
		swap(&x.UserId)
		if m.ranges(x.TextRanges) {
			changed = true
		}
	case *ttv1.PostMetrics:
		swap(&x.UserId)
	case *ttv1.Comment:
		swap(&x.UserId)
		if m.person(x.Author) {
			changed = true
		}
		if m.ranges(x.TextRanges) {
			changed = true
		}
	case *ttv1.Media:
		eu, byUser := m.user(x.UserId)
		ek, byKey := m.byKey[string(x.AuthorKey)]
		byKey = byKey && len(x.AuthorKey) > 0
		if !byUser && !byKey {
			return true, false
		}
		if x.Kind == ttv1.MediaKind_MEDIA_KIND_AVATAR {
			return false, true
		}
		if byUser {
			x.UserId = eu.StandIn
		}
		if byKey {
			x.AuthorKey = ek.StandInKey
		}
		changed = true
	case *ttv1.Follow:
		swap(&x.UserId)
		if m.person(x.Person) {
			x.Private, x.VideoCount, x.FollowerCount, x.FollowingCount = nil, nil, nil, nil
			changed = true
		}
	case *ttv1.PostSubtitles:
		swap(&x.UserId)
	}
	return true, changed
}

func kind(m proto.Message) string {
	switch m.(type) {
	case *ttv1.Account:
		return "account"
	case *ttv1.Post:
		return "post"
	case *ttv1.PostMetrics:
		return "post_metrics"
	case *ttv1.Comment:
		return "comment"
	case *ttv1.Media:
		return "media"
	case *ttv1.Follow:
		return "follow"
	case *ttv1.PostSubtitles:
		return "subtitle"
	}
	return "other"
}

// Media is the downloader's check before it stores a file: drop is true
// for an erased person's profile picture (never downloaded again);
// otherwise an erased person's user id and author key in md are replaced
// by the stand-in's.
func (s *Suppressor) Media(ctx context.Context, md *ttv1.Media) (drop bool, err error) {
	if s == nil || md == nil {
		return false, nil
	}
	m, err := s.find(ctx, []proto.Message{md})
	if err != nil {
		return false, err
	}
	if left, err := s.clearSounds(ctx, []proto.Message{md}, m); err != nil || len(left) == 0 {
		return err == nil, err // a cleared sound's cover
	}
	if m.empty() {
		return false, nil
	}
	keep, changed := m.rewrite(md)
	if !keep {
		metrics.ErasureSuppressed.WithLabelValues("media_download", "dropped").Inc()
	} else if changed {
		metrics.ErasureSuppressed.WithLabelValues("media_download", "rewritten").Inc()
	}
	return !keep, nil
}
