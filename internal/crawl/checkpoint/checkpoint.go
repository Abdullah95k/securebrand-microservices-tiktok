// Package checkpoint stores short-lived crawl progress in Redis: resume
// points within a pagination stream, completed-task markers, stream leases
// and per-post/thread caches used to decide whether a re-scrape is needed.
package checkpoint

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/redisx"
)

// State is the resume point of one task segment.
type State struct {
	Cursor         string `json:"cursor"`
	Pages          int    `json:"pages"`
	PostsSeen      int64  `json:"posts_seen,omitempty"`
	ConsecutiveOld int32  `json:"consecutive_old,omitempty"`
	NewestSeenUnix int64  `json:"newest_seen,omitempty"`
	ItemsSeen      int64  `json:"items_seen,omitempty"`
	// NewSeen counts the items newer than the newest one stored before the
	// pass (all of them without one).
	NewSeen int64 `json:"new_seen,omitempty"`
	// Walls counts login walls hit at WallCursor on distinct identities.
	Walls      int    `json:"walls,omitempty"`
	WallCursor string `json:"wall_cursor,omitempty"`
	// Stuck counts list pages in a row that held only the cursor's post
	// (tks's account stage).
	Stuck int `json:"stuck,omitempty"`
	// Counters of the pages this segment already read, so a retried or
	// redelivered segment that resumes at Cursor reports them too.
	Counters map[string]int64 `json:"counters,omitempty"`
}

// Resume adds the saved counters to c.
func (s State) Resume(c map[string]int64) {
	for k, v := range s.Counters {
		c[k] += v
	}
}

// Store is the Redis-backed store.
type Store struct {
	r *redis.Client
}

func New(r *redis.Client) *Store { return &Store{r: r} }

func ckptKey(lineage string, seq uint32) string {
	return redisx.KeyPrefix + "ckpt:" + lineage + ":" + strconv.FormatUint(uint64(seq), 10)
}

// Load returns the checkpoint of a segment, or ok=false.
func (s *Store) Load(ctx context.Context, lineage string, seq uint32) (State, bool, error) {
	b, err := s.r.Get(ctx, ckptKey(lineage, seq)).Bytes()
	if errors.Is(err, redis.Nil) {
		return State{}, false, nil
	}
	if err != nil {
		return State{}, false, err
	}
	var st State
	if err := json.Unmarshal(b, &st); err != nil {
		return State{}, false, nil
	}
	return st, true, nil
}

// Save writes a checkpoint (24h TTL).
func (s *Store) Save(ctx context.Context, lineage string, seq uint32, st State) error {
	b, _ := json.Marshal(st)
	return s.r.Set(ctx, ckptKey(lineage, seq), b, 24*time.Hour).Err()
}

// IsDone reports whether a task already completed.
func (s *Store) IsDone(ctx context.Context, taskID string) (bool, error) {
	n, err := s.r.Exists(ctx, redisx.KeyPrefix+"done:"+taskID).Result()
	return n > 0, err
}

// DoneTTL is how long a completed-task marker lives. It only has to
// outlast a copy of the task arriving again: a record produced twice or
// redelivered after a rebalance (next to the original, minutes), a retry
// (tks.task.retry.* at most 1 h, plus lag), and a job's life (the reaper
// closes one by scheduler.reaper_max_age, 24 h). A dead letter replayed on
// purpose clears its marker (ClearDone). At 7 days these markers were half
// of tks's Valkey keys and filled it (2026-11-14, OOM under noeviction).
const DoneTTL = 48 * time.Hour

// MarkDone records task completion (DoneTTL).
func (s *Store) MarkDone(ctx context.Context, taskID string) error {
	return s.r.Set(ctx, redisx.KeyPrefix+"done:"+taskID, "1", DoneTTL).Err()
}

// ClearDone forgets a task's completion, for a dead-lettered task replayed
// on purpose (a dead letter is marked done, so that redeliveries skip it).
func (s *Store) ClearDone(ctx context.Context, taskID string) error {
	return s.r.Del(ctx, redisx.KeyPrefix+"done:"+taskID).Err()
}

var extendScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0`)

var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`)

// Lease is an exclusive claim on a pagination stream.
type Lease struct {
	s      *Store
	key    string
	owner  string
	cancel context.CancelFunc
	done   chan struct{}
}

// Acquire claims scope for owner, one run of a task: while it runs, no other
// run gets the stream, not even another copy of the same task (a segment
// redelivered while its first run still goes). The lease is kept alive
// until Release; one left by a run that died expires after ttl.
func (s *Store) Acquire(ctx context.Context, scope, owner string, ttl time.Duration) (*Lease, bool, error) {
	k := redisx.KeyPrefix + "lease:" + scope
	ok, err := s.r.SetNX(ctx, k, owner, ttl).Result()
	if err != nil || !ok {
		return nil, false, err
	}
	hctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	l := &Lease{s: s, key: k, owner: owner, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(l.done)
		t := time.NewTicker(ttl / 3)
		defer t.Stop()
		for {
			select {
			case <-hctx.Done():
				return
			case <-t.C:
				extendScript.Run(hctx, s.r, []string{k}, owner, ttl.Milliseconds())
			}
		}
	}()
	return l, true, nil
}

// Release drops the lease if still owned.
func (l *Lease) Release(ctx context.Context) {
	l.cancel()
	<-l.done
	releaseScript.Run(context.WithoutCancel(ctx), l.s.r, []string{l.key}, l.owner)
}

// PostCache remembers what was collected for a post across jobs.
type PostCache struct {
	Reported        int64 `json:"reported"`
	NewestComment   int64 `json:"newest_comment"`
	ThreadsComplete bool  `json:"threads_complete"`
	// ReadAt is when the post's comments were last read (Unix seconds; 0
	// unknown): tks's comment windows space re-reads by it.
	ReadAt int64 `json:"read_at,omitempty"`
	// Light: that read left comments or replies out on purpose (tks's light
	// following): a full one of the post is due whatever its count.
	Light bool `json:"light,omitempty"`
}

const cacheTTL = 45 * 24 * time.Hour

func (s *Store) GetPost(ctx context.Context, postID int64) (PostCache, bool) {
	b, err := s.r.Get(ctx, redisx.KeyPrefix+"pc:"+strconv.FormatInt(postID, 10)).Bytes()
	if err != nil {
		return PostCache{}, false
	}
	var pc PostCache
	if json.Unmarshal(b, &pc) != nil {
		return PostCache{}, false
	}
	return pc, true
}

func (s *Store) SetPost(ctx context.Context, postID int64, pc PostCache) error {
	b, _ := json.Marshal(pc)
	return s.r.Set(ctx, redisx.KeyPrefix+"pc:"+strconv.FormatInt(postID, 10), b, cacheTTL).Err()
}

// MarkIncomplete records that some of a post's comments were not collected
// after its pass ended: a reply thread was cut short or dead-lettered. The
// post's next pass reads it whole (see Incomplete). Each mark is distinct,
// so a pass clears only the mark it began with.
func (s *Store) MarkIncomplete(ctx context.Context, postID int64) error {
	return s.r.Set(ctx, redisx.KeyPrefix+"pi:"+strconv.FormatInt(postID, 10), strconv.FormatInt(time.Now().UnixNano(), 10), cacheTTL).Err()
}

// Incomplete returns the post's mark ("" for none).
func (s *Store) Incomplete(ctx context.Context, postID int64) string {
	v, _ := s.r.Get(ctx, redisx.KeyPrefix+"pi:"+strconv.FormatInt(postID, 10)).Result()
	return v
}

var clearMarkScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
`)

// ClearIncomplete removes the mark if it is still the one a whole read of
// the post began with: one set since (a thread of that read lost too) stays.
func (s *Store) ClearIncomplete(ctx context.Context, postID int64, mark string) error {
	return clearMarkScript.Run(ctx, s.r, []string{redisx.KeyPrefix + "pi:" + strconv.FormatInt(postID, 10)}, mark).Err()
}

// GetThread returns the reply count collected last time for a comment.
func (s *Store) GetThread(ctx context.Context, commentID int64) (int64, bool) {
	v, err := s.r.Get(ctx, redisx.KeyPrefix+"tc:"+strconv.FormatInt(commentID, 10)).Int64()
	if err != nil {
		return 0, false
	}
	return v, true
}

func (s *Store) SetThread(ctx context.Context, commentID, replies int64) error {
	return s.r.Set(ctx, redisx.KeyPrefix+"tc:"+strconv.FormatInt(commentID, 10), replies, cacheTTL).Err()
}

// ClaimPostRead claims post's comment read for job, so a later job's check
// that sees the count grow again does not start a second read of the same
// post while this one runs (a check may start beside an earlier check whose
// comment work is still going). It reports false when another job holds the
// claim; the same job (a retried account task) may claim again. The claim
// ends with ReleasePostRead when the read ends, or after ttl.
func (s *Store) ClaimPostRead(ctx context.Context, postID int64, job string, ttl time.Duration) (bool, error) {
	k := redisx.KeyPrefix + "pr:" + strconv.FormatInt(postID, 10)
	ok, err := s.r.SetNX(ctx, k, job, ttl).Result()
	if err != nil || ok {
		return ok, err
	}
	holder, err := s.r.Get(ctx, k).Result()
	if errors.Is(err, redis.Nil) {
		return s.r.SetNX(ctx, k, job, ttl).Result()
	}
	return holder == job, err
}

// ReleasePostRead ends job's claim on post's comment read (a claim another
// job took after this one's expired is left alone).
func (s *Store) ReleasePostRead(ctx context.Context, postID int64, job string) error {
	k := redisx.KeyPrefix + "pr:" + strconv.FormatInt(postID, 10)
	return releaseScript.Run(ctx, s.r, []string{k}, job).Err()
}
