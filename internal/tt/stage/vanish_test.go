package stage

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/fakett"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/persist"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/topics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/tttest"
)

// store writes a job's post records to schema tt, as the persister would.
func store(t *testing.T, h *harness, job string) {
	t.Helper()
	ps := records(h, topics.Post, job, func() *ttv1.Post { return &ttv1.Post{} })
	w := &persist.Writer{DB: h.d.DB, Now: h.d.Now}
	if err := w.Posts(context.Background(), ps); err != nil {
		t.Fatal(err)
	}
}

// A stored post a full list page covering its date no longer returns is
// checked once on its page: a post made private (10216) is published as
// unavailable with the code and the exit's region; a code not known to mean
// a post that is gone marks nothing (T34), nor does a lock for the exit's
// country; four missing
// from one page is a reading problem, or, with check_crowded, settled one by
// one until one is still public; a private account's posts keep their
// status. A post once marked is not checked again, and one that comes back
// is published as visible (docs/tiktok/discovery-plan.md §17).
func TestPostsNoLongerPublic(t *testing.T) {
	h := newHarness(t, tttest.Options{})
	w := h.env.World
	accs := w.Accounts()
	a, b, c := accs[0], accs[1], accs[2]
	for _, acc := range accs {
		job := "backfill-" + acc.Username
		if st := h.check(job, commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username)); st.Counters["tasks_failed"] != 0 {
			t.Fatalf("%s: %v", acc.Username, st.Counters)
		}
		store(t, h, job)
	}

	w.Advance(time.Hour) // the marks come after the reads
	hidden, unknown, locked := a.Posts[20], a.Posts[35], a.Posts[5]
	w.HidePost(hidden, 10216)
	w.HidePost(unknown, 10299)
	w.HidePost(locked, 10231)
	for _, p := range append([]*fakett.Post(nil), b.Posts[16:20]...) {
		w.HidePost(p, 10216)
	}
	w.HidePost(c.Posts[20], 10216)
	w.Mutate(func() { c.Private = true })

	walk := func(acc *fakett.Account, job string) map[string]int64 {
		t.Helper()
		st := h.check(job, commonv1.CrawlMode_CRAWL_MODE_REFRESH, task.ScopeFromRef("u:"+acc.Username))
		if st.Counters["tasks_failed"] != 0 {
			t.Fatalf("%s: %v", job, st.Counters)
		}
		return st.Counters
	}
	unavailable := func(job string) map[int64]*ttv1.Post {
		out := map[int64]*ttv1.Post{}
		for id, p := range posts(h, job) {
			if p.Status == ttv1.PostStatus_POST_STATUS_UNAVAILABLE {
				out[id] = p
			}
		}
		return out
	}

	got := walk(a, "walk-a")
	marks := unavailable("walk-a")
	if p, ok := marks[hidden.ID]; !ok || len(marks) != 1 || p.GetStatusCode() != 10216 || p.StatusRegion != "IQ" ||
		p.UserId != a.UID || !p.CreatedAt.AsTime().Equal(hidden.Created) || p.Caption != "" {
		t.Fatalf("account a: marks %v", marks)
	}
	if got["vanish_unavailable"] != 1 || got["vanish_unknown_code"] != 1 || got["vanish_region_locked"] != 1 {
		t.Fatalf("account a: counters %v", got)
	}

	got = walk(b, "walk-b0")
	if got["vanish_reading_problem"] != 4 || len(unavailable("walk-b0")) != 0 || got["vanish_unavailable"] != 0 {
		t.Fatalf("account b: counters %v, marks %v", got, unavailable("walk-b0"))
	}
	// With check_crowded each is settled by its own page.
	h.d.Cfg.TT.Posts.Unavailable.CheckCrowded = true
	got = walk(b, "walk-b")
	if got["vanish_reading_problem"] != 0 || len(unavailable("walk-b")) != 4 || got["vanish_unavailable"] != 4 {
		t.Fatalf("account b: counters %v, marks %v", got, unavailable("walk-b"))
	}
	// Many left out by the list though still public: a reading problem, seen
	// at the first page; nothing is marked.
	store(t, h, "walk-b")
	w.Advance(time.Hour)
	w.Mutate(func() { b.Posts = slices.Delete(b.Posts, 16, 20) })
	got = walk(b, "walk-b2")
	if got["vanish_visible"] != 1 || got["vanish_reading_problem"] != 3 || len(unavailable("walk-b2")) != 0 {
		t.Fatalf("account b, posts left out: counters %v, marks %v", got, unavailable("walk-b2"))
	}
	// The next walk knows it and reads no page.
	if got = walk(b, "walk-b3"); got["vanish_visible"] != 0 || got["vanish_reading_problem"] != 4 {
		t.Fatalf("account b, posts left out, next walk: counters %v", got)
	}

	got = walk(c, "walk-c")
	if got["accounts_private"] != 1 || len(unavailable("walk-c")) != 0 {
		t.Fatalf("account c: counters %v", got)
	}

	// Stored as unavailable: the next walk does not read its page again. The
	// two not settled, still visible in the store, are asked for again, but
	// not within ask_again_after (the locked one: seven times that).
	store(t, h, "walk-a")
	got = walk(a, "walk-a2")
	if got["vanish_unavailable"] != 0 || got["vanish_unknown_code"] != 0 || got["vanish_asked_lately"] != 2 || len(unavailable("walk-a2")) != 0 {
		t.Fatalf("account a, second walk: counters %v", got)
	}
	w.Advance(21 * time.Hour)
	if got = walk(a, "walk-a2b"); got["vanish_unknown_code"] != 1 || got["vanish_region_locked"] != 0 {
		t.Fatalf("account a, a day later: counters %v", got)
	}

	// It comes back: listed, and stored as visible again.
	w.Advance(time.Hour)
	w.ShowPost(hidden)
	walk(a, "walk-a3")
	if p := posts(h, "walk-a3")[hidden.ID]; p == nil || p.Status != ttv1.PostStatus_POST_STATUS_VISIBLE {
		t.Fatalf("post back: %v", p)
	}
	store(t, h, "walk-a3")
	var status string
	if err := h.d.DB.QueryRow(context.Background(), `SELECT status FROM posts WHERE post_id = $1`, hidden.ID).Scan(&status); err != nil || status != "visible" {
		t.Fatalf("post back: stored %q (%v)", status, err)
	}
}

// An account removes many posts at once: each is confirmed on its own page
// over as many walks as the cap needs, the walks that leave some over say so
// (so the next check walks again), and all carry the moment of the walk that
// first missed them.
func TestMassRemovalIsOneMoment(t *testing.T) {
	h := newHarness(t, tttest.Options{})
	w := h.env.World
	b := w.Accounts()[1]
	cfg := &h.d.Cfg.TT.Posts.Unavailable
	cfg.CheckCrowded, cfg.MaxChecksCrowded = true, 5
	run := func(job string, mode commonv1.CrawlMode) map[string]int64 {
		t.Helper()
		st := h.check(job, mode, task.ScopeFromRef("u:"+b.Username))
		if st.Counters["tasks_failed"] != 0 {
			t.Fatalf("%s: %v", job, st.Counters)
		}
		store(t, h, job)
		return st.Counters
	}
	run("first", commonv1.CrawlMode_CRAWL_MODE_FULL)
	w.Advance(time.Hour)
	for _, p := range append([]*fakett.Post(nil), b.Posts[16:28]...) {
		w.DeletePost(p)
	}
	for i, want := range []struct{ marked, left int64 }{{5, 7}, {5, 2}, {2, 0}} {
		got := run("walk-"+strconv.Itoa(i), commonv1.CrawlMode_CRAWL_MODE_REFRESH)
		if got["vanish_unavailable"] != want.marked || got["vanish_left"] != want.left {
			t.Fatalf("walk %d: counters %v, want %+v", i, got, want)
		}
		w.Advance(3 * time.Hour)
	}
	var posts, moments, kept int
	if err := h.d.DB.QueryRow(context.Background(), `SELECT count(*), count(DISTINCT unavailable_since), count(*) FILTER (WHERE play_count > 0)
		FROM posts WHERE user_id = $1 AND status = 'unavailable'`, b.UID).Scan(&posts, &moments, &kept); err != nil {
		t.Fatal(err)
	}
	if posts != 12 || moments != 1 || kept == 0 {
		t.Fatalf("%d posts marked at %d moments, %d with their counts: want 12, 1 and counts kept", posts, moments, kept)
	}
}

// A quiet account: its list pages cover a week and hold a post or none, so
// with min_page_posts 14 its removed posts are never missed. With 0 every
// page is compared: a post gone from a week, a whole week gone, and the
// oldest post of all; the posts still listed are not asked for.
func TestQuietAccountsRemovedPosts(t *testing.T) {
	h := newHarness(t, tttest.Options{Faults: fakett.Faults{ListWindow: 7 * day}})
	w := h.env.World
	acc := w.AddAccount("quiet.poster", "", 12, 12*time.Hour, 5*day)
	cfg := &h.d.Cfg.TT.Posts.Unavailable
	run := func(job string, mode commonv1.CrawlMode) map[string]int64 {
		t.Helper()
		st := h.check(job, mode, task.ScopeFromRef("u:"+acc.Username))
		if st.Counters["tasks_failed"] != 0 {
			t.Fatalf("%s: %v", job, st.Counters)
		}
		store(t, h, job)
		return st.Counters
	}
	run("first", commonv1.CrawlMode_CRAWL_MODE_FULL)
	w.Advance(time.Hour)
	for _, p := range []*fakett.Post{acc.Posts[2], acc.Posts[5], acc.Posts[6], acc.Posts[11]} {
		w.HidePost(p, 10216)
	}
	if got := run("guarded", commonv1.CrawlMode_CRAWL_MODE_FULL); got["vanish_unavailable"] != 0 {
		t.Fatalf("short pages compared with the guard on: %v", got)
	}
	cfg.MinPagePosts, cfg.CheckCrowded = 0, true
	w.Advance(time.Hour)
	got := run("walk", commonv1.CrawlMode_CRAWL_MODE_FULL)
	if got["vanish_unavailable"] != 4 || got["vanish_visible"] != 0 {
		t.Fatalf("counters %v, want the 4 removed posts marked and no other asked for", got)
	}
}

// The fleet's cap on missing posts' pages: the rest is put off, also for
// other accounts, until the next step of the hour.
func TestMissingPostChecksAreCapped(t *testing.T) {
	h := newHarness(t, tttest.Options{})
	ctx := context.Background()
	at := time.Now()
	take := func(at time.Time) (bool, func()) {
		t.Helper()
		ok, back, err := h.d.Ckpt.TakeMissingCheck(ctx, 12, at)
		if err != nil {
			t.Fatal(err)
		}
		return ok, back
	}
	first, back := take(at)
	second, _ := take(at)
	third, _ := take(at)
	if !first || !second || third {
		t.Fatalf("12 an hour are 2 in 10 minutes: %v %v %v", first, second, third)
	}
	back()
	if again, _ := take(at); !again {
		t.Fatal("a check given back is not free")
	}
	if later, _ := take(at.Add(10 * time.Minute)); !later {
		t.Fatal("the next 10 minutes have no share")
	}

	b := h.env.World.Accounts()[1]
	cfg := &h.d.Cfg.TT.Posts.Unavailable
	run := func(job string, mode commonv1.CrawlMode) map[string]int64 {
		t.Helper()
		st := h.check(job, mode, task.ScopeFromRef("u:"+b.Username))
		store(t, h, job)
		return st.Counters
	}
	run("first", commonv1.CrawlMode_CRAWL_MODE_FULL)
	h.env.World.Advance(time.Hour)
	for _, p := range append([]*fakett.Post(nil), b.Posts[16:20]...) {
		h.env.World.DeletePost(p)
	}
	cfg.CheckCrowded, cfg.PerHour = true, 6 // one in 10 minutes, and 2 are used
	if got := run("walk", commonv1.CrawlMode_CRAWL_MODE_REFRESH); got["vanish_unavailable"] != 0 || got["vanish_deferred"] != 4 {
		t.Fatalf("over the cap: counters %v", got)
	}
}
