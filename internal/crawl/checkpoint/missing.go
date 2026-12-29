package checkpoint

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/redisx"
)

// Missing is what is known of a stored post the account's list left out.
type Missing struct {
	// Since is the walk that first left it out: one moment for all posts a
	// walk missed, so many deleted together stay recognisable even when
	// their pages are read over several walks.
	Since time.Time
	// Asked is when its page was last read without settling it (zero:
	// never), and Public whether that page still showed the post.
	Asked  time.Time
	Public bool
}

func missingKey(userID int64) string { return redisx.KeyPrefix + "mp:" + strconv.FormatInt(userID, 10) }

// MissingPosts returns the state of the account's posts a page of job's walk
// left out, noting those missed for the first time. lastSeen is when each
// was last read: one seen since it was first missed counts from this walk.
func (s *Store) MissingPosts(ctx context.Context, userID int64, job string, now time.Time, lastSeen map[int64]time.Time) (map[int64]Missing, error) {
	wk := redisx.KeyPrefix + "mw:" + job
	if err := s.r.SetNX(ctx, wk, now.UnixMilli(), 7*24*time.Hour).Err(); err != nil {
		return nil, err
	}
	ms, err := s.r.Get(ctx, wk).Int64()
	if err != nil {
		return nil, err
	}
	walk := time.UnixMilli(ms)
	ids := make([]int64, 0, len(lastSeen))
	fields := make([]string, 0, len(lastSeen))
	for id := range lastSeen {
		ids = append(ids, id)
		fields = append(fields, strconv.FormatInt(id, 10))
	}
	if len(ids) == 0 {
		return map[int64]Missing{}, nil
	}
	vals, err := s.r.HMGet(ctx, missingKey(userID), fields...).Result()
	if err != nil {
		return nil, err
	}
	out := map[int64]Missing{}
	fresh := map[string]any{}
	for i, id := range ids {
		if v, ok := vals[i].(string); ok {
			if m, ok := parseMissing(v); ok && m.Since.After(lastSeen[id]) {
				out[id] = m
				continue
			}
		}
		m := Missing{Since: walk}
		if !walk.After(lastSeen[id]) {
			m.Since = now // read after the walk began, and gone since
		}
		out[id] = m
		fresh[fields[i]] = m.String()
	}
	if len(fresh) > 0 {
		pipe := s.r.TxPipeline()
		pipe.HSet(ctx, missingKey(userID), fresh)
		pipe.Expire(ctx, missingKey(userID), cacheTTL)
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// SetMissing stores a missing post's state.
func (s *Store) SetMissing(ctx context.Context, userID, postID int64, m Missing) error {
	return s.r.HSet(ctx, missingKey(userID), strconv.FormatInt(postID, 10), m.String()).Err()
}

// DropMissing forgets a missing post: it is settled.
func (s *Store) DropMissing(ctx context.Context, userID, postID int64) error {
	return s.r.HDel(ctx, missingKey(userID), strconv.FormatInt(postID, 10)).Err()
}

func (m Missing) String() string {
	asked, public := int64(0), 0
	if !m.Asked.IsZero() {
		asked = m.Asked.UnixMilli()
	}
	if m.Public {
		public = 1
	}
	return fmt.Sprintf("%d %d %d", m.Since.UnixMilli(), asked, public)
}

func parseMissing(v string) (Missing, bool) {
	var since, asked int64
	var public int
	if _, err := fmt.Sscanf(v, "%d %d %d", &since, &asked, &public); err != nil {
		return Missing{}, false
	}
	m := Missing{Since: time.UnixMilli(since), Public: public == 1}
	if asked > 0 {
		m.Asked = time.UnixMilli(asked)
	}
	return m, true
}

// missingBucket is the step the hourly cap on missing posts' pages is
// counted in, so an hour's share is not used up at once.
const missingBucket = 10 * time.Minute

// TakeMissingCheck takes one of the fleet's perHour reads of missing posts'
// pages. ok is false once this step's share is used; giveBack returns one
// that went unused.
func (s *Store) TakeMissingCheck(ctx context.Context, perHour int, now time.Time) (ok bool, giveBack func(), err error) {
	k := redisx.KeyPrefix + "mc:" + strconv.FormatInt(now.UnixMilli()/missingBucket.Milliseconds(), 10)
	pipe := s.r.TxPipeline()
	n := pipe.Incr(ctx, k)
	pipe.Expire(ctx, k, 2*missingBucket)
	if _, err := pipe.Exec(ctx); err != nil {
		return false, nil, err
	}
	giveBack = func() { _ = s.r.Decr(ctx, k).Err() }
	if n.Val() > int64(max(1, perHour*int(missingBucket/time.Minute)/60)) {
		giveBack()
		return false, nil, nil
	}
	return true, giveBack, nil
}
