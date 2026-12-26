package checkpoint

import (
	"context"
	"strconv"
	"time"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/redisx"
)

// ListTally is what one read of a post's comment list came to, over all
// its segments: it tells a list that ended early from one whose pages skip
// comments and from one that repeats them.
type ListTally struct {
	Advanced int64 // positions the pages moved the offset on
	Listed   int64 // top-level comments on the pages
	Unique   int64 // different ones (an estimate, within about 1 %)
	Replies  int64 // replies TikTok counts under them
	Total    int64 // the highest comment total TikTok gave
	Asked    bool  // the end was asked for a second time
	AskedAt  int64 // Listed when it was
}

// Covered is how many comments the read accounts for: each different
// top-level comment and the replies TikTok counts under it.
func (t ListTally) Covered() int64 {
	if t.Listed == 0 {
		return 0
	}
	return t.Unique + int64(float64(t.Replies)*float64(min(t.Unique, t.Listed))/float64(t.Listed))
}

const tallyTTL = 24 * time.Hour

func tallyKeys(lineage string) (sums, ids string) {
	return redisx.KeyPrefix + "clt:" + lineage, redisx.KeyPrefix + "clu:" + lineage
}

// AddList adds one page to the read's tally and returns it. The comment
// ids go into a HyperLogLog: a count, not a list.
func (s *Store) AddList(ctx context.Context, lineage string, page ListTally, ids []int64) (ListTally, error) {
	sums, uniq := tallyKeys(lineage)
	pipe := s.r.TxPipeline()
	pipe.HIncrBy(ctx, sums, "advanced", page.Advanced)
	pipe.HIncrBy(ctx, sums, "listed", page.Listed)
	pipe.HIncrBy(ctx, sums, "replies", page.Replies)
	pipe.PExpire(ctx, sums, tallyTTL)
	if len(ids) > 0 {
		vals := make([]any, len(ids))
		for i, id := range ids {
			vals[i] = id
		}
		pipe.PFAdd(ctx, uniq, vals...)
		pipe.PExpire(ctx, uniq, tallyTTL)
	}
	all := pipe.HGetAll(ctx, sums)
	n := pipe.PFCount(ctx, uniq)
	if _, err := pipe.Exec(ctx); err != nil {
		return ListTally{}, err
	}
	m := all.Val()
	num := func(f string) int64 { v, _ := strconv.ParseInt(m[f], 10, 64); return v }
	out := ListTally{Advanced: num("advanced"), Listed: num("listed"), Replies: num("replies"), Unique: n.Val(),
		Total: num("total"), Asked: m["asked"] != "", AskedAt: num("asked")}
	if page.Total > out.Total {
		out.Total = page.Total
		if err := s.r.HSet(ctx, sums, "total", page.Total).Err(); err != nil {
			return ListTally{}, err
		}
	}
	return out, nil
}

// AskedAgain notes that the read's end is asked for a second time, after
// listed comments.
func (s *Store) AskedAgain(ctx context.Context, lineage string, listed int64) error {
	sums, _ := tallyKeys(lineage)
	return s.r.HSet(ctx, sums, "asked", listed).Err()
}

// DropList forgets a finished read's tally.
func (s *Store) DropList(ctx context.Context, lineage string) {
	sums, uniq := tallyKeys(lineage)
	_ = s.r.Del(ctx, sums, uniq).Err()
}
