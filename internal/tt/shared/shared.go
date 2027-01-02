// Package shared is the brake of the shared addresses (platform D-233;
// tt.proxy.shared): a second group of exits that strangers use too, so
// TikTok may wall them more than the owner's own. Each address paces and
// rests by itself as every exit does (internal/scrape/proxy). This is the
// group's: when too many of the fleet's answers on it are walls, the whole
// group rests, and after a few rests in a week it stays off until somebody
// switches it on (tksctl shared-addresses on). Its work waits meanwhile and
// never moves to the other exits.
//
// The counts are in Valkey, so that every crawler adds to the same ones and
// a restart forgets nothing.
package shared

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/redisx"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/detect"
)

// States of the group.
const (
	Open    = "open"
	Resting = "resting"
	Off     = "off"
)

const (
	bucket = 5 * time.Minute
	window = time.Hour
	week   = 7 * 24 * time.Hour
	// few is how many answers are enough when half of them are walls: a
	// group that bad does not wait for min_answers.
	few = 10
)

// Guard counts the group's answers and says whether it may be used.
type Guard struct {
	R  *redis.Client
	NS string // the topic prefix, as every fleet-wide key's
	// Cfg is tt.proxy.shared.
	Cfg config.SharedExits
	Now func() time.Time

	mu     sync.Mutex
	state  string
	readAt time.Time
}

// stateFor is how long a state read is used before it is read again.
const stateFor = 10 * time.Second

func (g *Guard) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}
	return time.Now()
}

func (g *Guard) key(k string) string { return redisx.KeyPrefix + g.NS + "shared:" + k }

func (g *Guard) window(at time.Time) string {
	return g.key("w:" + strconv.FormatInt(at.Truncate(bucket).Unix(), 10))
}

// Walled reports whether an answer is a wall: a block, a captcha, a login
// wall, or the empty answer of a refused call.
func Walled(c detect.Class) bool { return c.Blocking() || c == detect.RegistryStale }

// State reads the group's state.
func (g *Guard) State(ctx context.Context) (string, error) {
	n, err := g.R.Exists(ctx, g.key("off")).Result()
	if err != nil {
		return "", err
	}
	if n > 0 {
		return Off, nil
	}
	until, err := g.R.Get(ctx, g.key("rest")).Int64()
	switch {
	case errors.Is(err, redis.Nil):
		return Open, nil
	case err != nil:
		return "", err
	case g.now().UnixMilli() < until:
		return Resting, nil
	}
	return Open, nil
}

// IsOpen reports whether the group may be used, from a state at most ten
// seconds old. When Valkey can't say, it may not.
func (g *Guard) IsOpen(ctx context.Context) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.state != "" && g.now().Sub(g.readAt) < stateFor {
		return g.state == Open
	}
	st, err := g.State(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("shared addresses: state not read; not used", "err", err)
		}
		return false
	}
	g.state, g.readAt = st, g.now()
	return st == Open
}

// Observe counts one answer on the group and rests it when too many of the
// last hour's are walls: page loads and calls each apart. A transport
// failure or a passing error says nothing of walls.
func (g *Guard) Observe(c detect.Class, pageLoad bool) {
	if c != detect.OK && c != detect.ContentUnavailable && !Walled(c) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := g.observe(ctx, c, pageLoad); err != nil {
		slog.Warn("shared addresses: answer not counted", "err", err)
	}
}

func (g *Guard) observe(ctx context.Context, c detect.Class, pageLoad bool) error {
	now := g.now()
	kind := "call"
	if pageLoad {
		kind = "page"
	}
	k := g.window(now)
	_, err := g.R.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HIncrBy(ctx, k, kind, 1)
		if Walled(c) {
			p.HIncrBy(ctx, k, kind+"_walled", 1)
		}
		p.Expire(ctx, k, 2*window)
		return nil
	})
	if err != nil || !Walled(c) {
		return err
	}
	var keys []string
	var got []*redis.SliceCmd
	if _, err := g.R.Pipelined(ctx, func(p redis.Pipeliner) error {
		for at := now.Add(-window + bucket); !at.After(now); at = at.Add(bucket) {
			w := g.window(at)
			keys = append(keys, w)
			got = append(got, p.HMGet(ctx, w, kind, kind+"_walled"))
		}
		return nil
	}); err != nil {
		return err
	}
	var all, walled int64
	for _, r := range got {
		v := r.Val()
		all, walled = all+num(v[0]), walled+num(v[1])
	}
	share := float64(walled) / float64(max(all, 1))
	if !(all >= int64(g.Cfg.MinAnswers) && share > g.Cfg.MaxWalled) && !(all >= few && share >= 0.5) {
		return nil
	}
	return g.rest(ctx, now, keys, kind, all, walled)
}

// rest puts the group to rest, once however many crawlers see it is due,
// and off when it rested too often this week.
func (g *Guard) rest(ctx context.Context, now time.Time, windows []string, kind string, all, walled int64) error {
	until := now.Add(g.Cfg.Rest)
	if old, err := g.R.Get(ctx, g.key("rest")).Int64(); err == nil && old <= now.UnixMilli() {
		g.R.Del(ctx, g.key("rest")) // over, not expired yet
	}
	first, err := g.R.SetNX(ctx, g.key("rest"), until.UnixMilli(), g.Cfg.Rest).Result()
	if err != nil || !first {
		return err
	}
	rests := g.key("rests")
	var n *redis.IntCmd
	if _, err := g.R.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.ZAdd(ctx, rests, redis.Z{Score: float64(now.Unix()), Member: now.UnixNano()})
		p.ZRemRangeByScore(ctx, rests, "-inf", strconv.FormatInt(now.Add(-week).Unix(), 10))
		n = p.ZCard(ctx, rests)
		p.Expire(ctx, rests, week)
		// After the rest the count starts anew.
		p.Del(ctx, windows...)
		return nil
	}); err != nil {
		return err
	}
	g.mu.Lock()
	g.state = "" // read anew
	g.mu.Unlock()
	metrics.SharedRests.Inc()
	slog.Warn("shared addresses: too many walls; the group rests", "kind", kind, "answers", all, "walled", walled,
		"until", until.UTC(), "rests_this_week", n.Val())
	if n.Val() < int64(g.Cfg.OffAfter) {
		return nil
	}
	slog.Error("shared addresses: switched off until tksctl shared-addresses on", "rests_this_week", n.Val())
	return g.R.Set(ctx, g.key("off"), now.UTC().Format(time.RFC3339), 0).Err()
}

// On ends a rest and switches the group on again, its week's rests
// forgotten.
func (g *Guard) On(ctx context.Context) error {
	g.mu.Lock()
	g.state = ""
	g.mu.Unlock()
	return g.R.Del(ctx, g.key("off"), g.key("rest"), g.key("rests")).Err()
}

// Publish sets tks_shared_addresses_state.
func (g *Guard) Publish(ctx context.Context) error {
	st, err := g.State(ctx)
	if err != nil {
		return err
	}
	for _, s := range []string{Open, Resting, Off} {
		v := 0.0
		if s == st {
			v = 1
		}
		metrics.SharedState.WithLabelValues(s).Set(v)
	}
	return nil
}

func num(v any) int64 {
	s, _ := v.(string)
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}
