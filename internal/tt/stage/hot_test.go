package stage

import (
	"context"
	"slices"
	"testing"
	"time"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/fakett"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/tttest"
)

// A HOT account's check (owner D-088) reads its list back to 72 h, so every
// post its comment windows cover is seen, and re-reads comments at each
// check under 48 h, every 3 h to 72 h, then as usual; never the quiet
// accounts' windows. With tt.hot off, or for the rest, nothing changes.
func TestHotAccountCheck(t *testing.T) {
	h := newHarness(t, tttest.Options{Spec: fakett.Spec{Seed: 5, Accounts: 1, PostsPerAccount: 60, PostSpacing: 2 * time.Hour}})
	ctx := context.Background()
	acc := h.env.World.Accounts()[0]
	cfg := &h.d.Cfg.TT
	cfg.Freshness.QuietCommentWindows, cfg.Freshness.QuietBelowPostsPerDay = cfg.Freshness.CommentWindows[2:], 1000 // everyone is quiet
	if _, err := h.d.DB.Exec(ctx, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, posts_per_day, hot)
		VALUES ('u:x', $1, 9900, now(), now(), 0.01, true)`, acc.UID); err != nil {
		t.Fatal(err)
	}
	sc := task.ScopeFromRef("u:" + acc.Username)
	h.check("first", commonv1.CrawlMode_CRAWL_MODE_FULL, sc)
	posts := func(job string) int64 {
		st := h.check(job, commonv1.CrawlMode_CRAWL_MODE_INCREMENTAL, task.ScopeFromRef("u:"+acc.Username))
		return st.Counters["posts"]
	}
	in72 := int64(len(inWindow(h.env.World, acc, 3)))
	if got := posts("off"); got >= in72 {
		t.Fatalf("a normal check read %d posts, want only the first page's (72 h hold %d)", got, in72)
	}
	cfg.Hot.Enabled = true
	if got := posts("hot"); got < in72 {
		t.Errorf("a HOT check read %d posts, want at least the %d of 72 h", got, in72)
	}
	if !h.d.hot(ctx, acc.UID) || h.d.hot(ctx, acc.UID+1) {
		t.Error("hot() is wrong for the HOT account or another")
	}
	ws := cfg.Hot.Windows(cfg.Freshness.CommentWindows)
	if slices.Equal(ws, cfg.Freshness.QuietCommentWindows) {
		t.Error("a HOT account got the quiet windows")
	}
	now := time.Now()
	for _, c := range []struct {
		age, ago time.Duration
		want     bool
	}{
		{47 * time.Hour, 30 * time.Minute, true}, // each check
		{60 * time.Hour, 2 * time.Hour, false},
		{60 * time.Hour, 3*time.Hour + time.Minute, true},
		{4 * day, 4 * time.Hour, false}, // the usual windows
		{4 * day, 25 * time.Hour, true},
		{20 * day, 3 * day, false},
	} {
		if got := commentsDue(ws, now, now.Add(-c.age), now.Add(-c.ago).Unix(), commonv1.CrawlMode_CRAWL_MODE_INCREMENTAL); got != c.want {
			t.Errorf("a post %v old read %v ago: due %v, want %v", c.age, c.ago, got, c.want)
		}
	}
}
