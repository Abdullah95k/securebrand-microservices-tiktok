package stage

import (
	"context"
	"slices"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/fakett"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/tttest"
)

// Light following end to end against fakett (owner D-232): every post comes;
// comments only of posts a day old with at least ten, the top 50 in one
// request, at most five threads of four replies or more, one page each; such
// posts are partly read and prove no deletion; day 7 reads again what grew;
// and once the account is followed fully, everything left out is read.
func TestLightFollowing(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments, Spec: fakett.Spec{Seed: 9, Accounts: 1, PostsPerAccount: 5,
		MaxComments: 3, PostSpacing: 5 * time.Hour}}, &testSigner{})
	h.d.Cfg.TT.CommentsPageSize, h.d.Cfg.TT.RepliesPageSize = 50, 20
	h.d.Cfg.TT.Light.Mode = config.LightOn
	h.following = tkstaskv1.Following_FOLLOWING_LIGHT
	w := h.env.World
	acc := w.Accounts()[0]
	big, small, fresh := w.AddPost(acc, 80), w.AddPost(acc, 7), (*fakett.Post)(nil)
	for i := range 7 {
		w.AddReplies(big.Comments[i], 30-i) // seven threads over a page, or near
	}
	w.Advance(25 * time.Hour)
	fresh = w.AddPost(acc, 60)
	sc := func() *tkstaskv1.AccountScope { return task.ScopeFromRef("u:" + acc.Username) }
	state := func(job string, p *fakett.Post) string {
		t.Helper()
		sts, err := h.d.Jobs.Posts(context.Background(), job)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range sts {
			if s.PostID == p.ID {
				return s.State
			}
		}
		return ""
	}

	st := h.check("first", commonv1.CrawlMode_CRAWL_MODE_FULL, sc())
	if st.Counters["tasks_failed"] != 0 || st.Counters["posts"] != int64(len(acc.Posts)) {
		t.Fatalf("counters %v, want all %d posts", st.Counters, len(acc.Posts))
	}
	if read := postTasks(h, "first"); len(read) != 1 || read[big.ID] == nil {
		t.Fatalf("read %v, want only the day-old post with enough comments", keys(read))
	}
	top, replies := 0, map[int64]int{}
	for _, c := range comments(h, "first") {
		if !c.Top {
			t.Errorf("comment %d (depth %d) of a look that left others out is not marked", c.CommentId, c.Depth)
		}
		if c.Depth == 0 {
			top++
		} else {
			replies[c.GetParentCommentId()]++
		}
	}
	threads := 0
	for _, n := range replies {
		if n > 1 { // more than the one quoted inline
			threads++
		}
		if n > 21 {
			t.Errorf("%d replies of one thread, want one page", n)
		}
	}
	if top != 50 || threads != 5 || st.Counters["reply_pages"] != 5 || st.Counters["comment_pages"] != 1 {
		t.Errorf("%d comments, %d threads, counters %v; want 50 in one page and 5 threads of one page", top, threads, st.Counters)
	}
	if got := state("first", big); got != jobs.PostPartial {
		t.Errorf("state %q, want partly read", got)
	}
	if got := state("first", small); got != jobs.PostSkipped {
		t.Errorf("a post with few comments: %q, want skipped", got)
	}
	if passes, _, err := h.d.Jobs.Passes(context.Background(), "first"); err != nil || len(passes) != 0 {
		t.Errorf("passes %v (%v): a partial read proves no deletion", passes, err)
	}

	// Two days later: the new post's look; the big one waits for day 7.
	w.Advance(25 * time.Hour)
	w.AddComments(big, 100) // by more than a quarter, replies included
	h.check("second", commonv1.CrawlMode_CRAWL_MODE_INCREMENTAL, sc())
	if read := postTasks(h, "second"); len(read) != 1 || read[fresh.ID] == nil {
		t.Fatalf("read %v, want only the newer post's look", keys(read))
	}
	w.Advance(5 * 24 * time.Hour)
	h.check("day 7", commonv1.CrawlMode_CRAWL_MODE_REFRESH, sc())
	if read := postTasks(h, "day 7"); len(read) != 1 || read[big.ID] == nil {
		t.Fatalf("read %v, want only the post that grew", keys(read))
	}
	passes, _, err := h.d.Jobs.Passes(context.Background(), "day 7")
	if err != nil || len(passes) != 0 {
		t.Errorf("passes %v (%v): a partial read proves no deletion", passes, err)
	}

	// Followed fully: what was left out is read at once, nothing grown.
	h.following = tkstaskv1.Following_FOLLOWING_UNSPECIFIED
	st = h.check("full", commonv1.CrawlMode_CRAWL_MODE_REFRESH, sc())
	read := postTasks(h, "full")
	for _, p := range []*fakett.Post{big, small, fresh} {
		if read[p.ID] == nil {
			t.Errorf("post %d not read once followed fully", p.ID)
			continue
		}
		sameComments(t, comments(h, "full"), p)
		for _, c := range comments(h, "full") {
			if c.Top {
				t.Errorf("comment %d still marked after a whole read", c.CommentId)
			}
		}
		if got := state("full", p); got != jobs.PostComplete {
			t.Errorf("post %d: %q, want complete", p.ID, got)
		}
	}
	if st.Counters["tasks_failed"] != 0 {
		t.Errorf("counters %v", st.Counters)
	}
	h.check("again", commonv1.CrawlMode_CRAWL_MODE_REFRESH, sc())
	if read := postTasks(h, "again"); len(read) != 0 {
		t.Errorf("read again without a reason: %v", keys(read))
	}
}

// A look that reads everything there is marks nothing and the post is
// complete; the same comments of a later look that leaves some out are
// marked.
func TestLightLookWhole(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments, Spec: fakett.Spec{Seed: 9, Accounts: 1, PostsPerAccount: 2,
		MaxComments: 3, PostSpacing: 5 * time.Hour}}, &testSigner{})
	h.d.Cfg.TT.CommentsPageSize, h.d.Cfg.TT.RepliesPageSize = 20, 20 // three requests a look
	h.d.Cfg.TT.Light.Mode = config.LightOn
	h.following = tkstaskv1.Following_FOLLOWING_LIGHT
	w := h.env.World
	acc := w.Accounts()[0]
	p := w.AddPost(acc, 45)
	w.AddReplies(p.Comments[3], 12)
	w.Advance(25 * time.Hour)
	marked := func(job string) (all, top int) {
		for _, c := range comments(h, job) {
			all++
			if c.Top {
				top++
			}
		}
		return all, top
	}
	h.check("whole", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	sameComments(t, comments(h, "whole"), p)
	if all, top := marked("whole"); top != 0 || all == 0 {
		t.Errorf("%d of %d marked, want none of a whole read", top, all)
	}
	w.AddComments(p, 60)
	w.Advance(6 * 24 * time.Hour)
	h.check("day 7", commonv1.CrawlMode_CRAWL_MODE_REFRESH, task.ScopeFromRef("u:"+acc.Username))
	if all, top := marked("day 7"); top != all || all < 50 {
		t.Errorf("%d of %d marked, want all of a look that left some out", top, all)
	}
}

func leftOut(t *testing.T, what string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.LightLeftOut.WithLabelValues(what).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

// In record mode an account is read as without it, and what light
// following would leave out is counted.
func TestLightRecord(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments, Spec: fakett.Spec{Seed: 9, Accounts: 1, PostsPerAccount: 5,
		MaxComments: 3, PostSpacing: 5 * time.Hour}}, &testSigner{})
	h.d.Cfg.TT.CommentsPageSize, h.d.Cfg.TT.RepliesPageSize = 50, 20
	h.d.Cfg.TT.Light.Mode = config.LightRecord
	h.following = tkstaskv1.Following_FOLLOWING_LIGHT_RECORD
	w := h.env.World
	acc := w.Accounts()[0]
	big := w.AddPost(acc, 80)
	for i := range 7 {
		w.AddReplies(big.Comments[i], 10)
	}
	w.Advance(25 * time.Hour)
	before := map[string]float64{}
	for _, k := range []string{"small_post", "comment", "thread"} {
		before[k] = leftOut(t, k)
	}
	h.check("first", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	got, small := comments(h, "first"), 0
	for _, p := range acc.Posts {
		sameComments(t, got, p)
		if n := len(p.Comments); n > 0 && n < 10 {
			small++
		}
	}
	for k, want := range map[string]float64{"small_post": float64(small), "comment": 37, "thread": 2} {
		// comment: 80 and the 7 quoted replies, less 50.
		if n := leftOut(t, k) - before[k]; n != want {
			t.Errorf("%s: %v counted, want %v", k, n, want)
		}
	}
}

// A light account's profile page is due weekly, and does not push a full
// one's back while it waits for its week.
func TestLightPageWeekly(t *testing.T) {
	h := newHarness(t, tttest.Options{})
	ctx := context.Background()
	h.d.Cfg.TT.Light.Mode = config.LightOn
	h.d.Cfg.TT.Freshness.RefreshPerHour = 1 // two until the next check
	now := h.d.now()
	for i := range 3 {
		if _, err := h.d.DB.Exec(ctx, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status, profile_refreshed_at)
			VALUES ($1, 'S' || $1::bigint, 'u' || $1::bigint, '\x01', 'active', $2)`, 9000+i, now.Add(-5*24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		if _, err := h.d.DB.Exec(ctx, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, following)
			VALUES ('id:' || $1::bigint, $1, 9900, now(), now(), 'light')`, 9000+i); err != nil {
			t.Fatal(err)
		}
	}
	s := &AccountStage{D: h.d}
	due := func(f tkstaskv1.Following, days float64) bool {
		at := timestamppb.New(now.Add(-time.Duration(days * 24 * float64(time.Hour))))
		return s.refreshDue(ctx, &tkstaskv1.Task{Lane: tkstaskv1.Lane_LANE_P1, Limits: &tkstaskv1.Limits{Following: f}},
			&tkstaskv1.AccountScope{AccountSeenAt: at, PageSeenAt: at}, map[string]int64{})
	}
	got := []bool{due(tkstaskv1.Following_FOLLOWING_LIGHT, 5), due(tkstaskv1.Following_FOLLOWING_LIGHT, 8),
		due(tkstaskv1.Following_FOLLOWING_UNSPECIFIED, 2), due(tkstaskv1.Following_FOLLOWING_LIGHT_RECORD, 2)}
	if !slices.Equal(got, []bool{false, true, true, true}) {
		t.Errorf("light 5 days, light 8 days, full 2 days, recorded 2 days: %v", got)
	}
}
