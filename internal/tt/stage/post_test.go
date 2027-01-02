package stage

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/fakett"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/session"
	shared "github.com/abdullah95k/securebrand-microservices-tiktok/internal/store"
	ttclient "github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/client"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/parse"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/topics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/tttest"
)

// testSigner stands in for the browser pages (internal/tt/sign has their
// own tests with Chromium): it adds the parameter fakett checks, and fails
// the first failFirst calls.
type testSigner struct {
	calls     atomic.Int64
	failFirst int64
}

func (s *testSigner) SignURL(_ context.Context, _ *session.Identity, _, raw, _ string) (string, error) {
	if s.calls.Add(1) <= s.failFirst {
		return "", errors.New("no signer page")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("X-Gnarly", "test-signature")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// signedComments is fakett answering comment and reply calls only when
// signed, as TikTok does (C2, C3).
var signedComments = fakett.Faults{RequireSignature: true, SignedPaths: []string{"/api/comment/list/", "/api/comment/list/reply/"}}

// commentHarness runs every stage, with the comment calls signed by s (nil:
// none, so they go out unsigned).
func commentHarness(t *testing.T, o tttest.Options, s ttclient.URLSigner) *harness {
	t.Helper()
	h := newHarness(t, o)
	h.runComments = true
	h.d.Cfg.TT.CommentsPageSize = 10 // continuations within a post's comments
	if s != nil {
		h.d.Client.Signer = ttclient.SignerFor(config.SignerBrowser, s)
	}
	return h
}

func comments(h *harness, job string) map[int64]*ttv1.Comment {
	out := map[int64]*ttv1.Comment{}
	for _, c := range records(h, topics.Comment, job, func() *ttv1.Comment { return &ttv1.Comment{} }) {
		out[c.CommentId] = c
	}
	return out
}

// sameComments compares the comments published for a post with fakett's:
// every top-level comment and reply, nothing else.
func sameComments(t *testing.T, got map[int64]*ttv1.Comment, p *fakett.Post) {
	t.Helper()
	want := 0
	check := func(c *fakett.Comment, parent int64) {
		want++
		g, ok := got[c.ID]
		switch {
		case !ok:
			t.Errorf("post %d: comment %d (parent %d) missing", p.ID, c.ID, parent)
		case g.PostId != p.ID, g.UserId != p.Owner.UID, g.Text != c.Text, g.GetLikeCount() != c.Likes,
			g.GetAuthor().GetUserId() != c.Author.UID, len(g.GetAuthor().GetAuthorKey()) == 0, !g.CreatedAt.AsTime().Equal(c.Created):
			t.Errorf("post %d: comment %d: got %+v", p.ID, c.ID, g)
		case parent == 0 && (g.Depth != 0 || g.ParentCommentId != nil || g.GetReplyCount() != int64(len(c.Replies))):
			t.Errorf("post %d: top-level comment %d: depth %d parent %v replies %d", p.ID, c.ID, g.Depth, g.ParentCommentId, g.GetReplyCount())
		case parent != 0 && (g.Depth != 1 || g.GetParentCommentId() != parent):
			t.Errorf("post %d: reply %d: depth %d parent %d, want %d", p.ID, c.ID, g.Depth, g.GetParentCommentId(), parent)
		}
	}
	for _, c := range p.Comments {
		check(c, 0)
		for _, r := range c.Replies {
			check(r, c.ID)
		}
	}
	n := 0
	for _, g := range got {
		if g.PostId == p.ID {
			n++
		}
	}
	if n != want {
		t.Errorf("post %d: %d comments published, want %d", p.ID, n, want)
	}
}

// A backfill with comments: every post's top-level comments and replies,
// read through the signer (every comment and reply call signed, the list
// never), equal fakett's; a thread task only for comments with more replies
// than the one quoted inline; each post's read is recorded for the next
// check's "count went up" rule.
func TestCommentsEqualGroundTruth(t *testing.T) {
	sg := &testSigner{}
	h := commentHarness(t, tttest.Options{Faults: signedComments}, sg)
	w := h.env.World
	acc := w.Accounts()[0]
	st := h.check("comments-backfill", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	if st.Counters["tasks_failed"] != 0 || st.Counters["lists_first_post"] != 1 {
		t.Fatalf("counters %v", st.Counters)
	}
	got := comments(h, "comments-backfill")
	threads, withComments := int64(0), 0
	for _, p := range acc.Posts {
		sameComments(t, got, p)
		for _, c := range p.Comments {
			if len(c.Replies) > 1 {
				threads++
			}
		}
		if len(p.Comments) == 0 {
			continue
		}
		withComments++
		pc, ok := h.d.Ckpt.GetPost(context.Background(), p.ID)
		if !ok || pc.Reported != p.CommentCount() || pc.ReadAt == 0 || !pc.ThreadsComplete {
			t.Errorf("post %d: cache %+v (ok %v), want reported %d", p.ID, pc, ok, p.CommentCount())
		}
	}
	if st.Counters["threads_spawned"] != threads {
		t.Errorf("%d thread tasks, want %d (comments with more replies than the inline one)", st.Counters["threads_spawned"], threads)
	}
	if st.Counters["comments"]+st.Counters["replies"] < int64(len(got)) {
		t.Errorf("counters %v for %d comments", st.Counters, len(got))
	}
	states, err := h.d.Jobs.Posts(context.Background(), "comments-backfill")
	if err != nil {
		t.Fatal(err)
	}
	complete := 0
	for _, ps := range states {
		if ps.State == jobs.PostComplete {
			complete++
		}
	}
	if complete < withComments {
		t.Errorf("%d posts complete, want %d", complete, withComments)
	}
	for _, path := range []string{"/api/comment/list/", "/api/comment/list/reply/"} {
		reqs := h.env.Requests(path)
		if len(reqs) == 0 {
			t.Fatalf("no %s calls", path)
		}
		for _, r := range reqs {
			if u, _ := url.Parse(r.URL); u.Query().Get("X-Gnarly") == "" {
				t.Fatalf("an unsigned %s call: %s", path, r.URL)
			}
		}
	}
	if int(sg.calls.Load()) != len(h.env.Requests("/api/comment/list/"))+len(h.env.Requests("/api/comment/list/reply/")) {
		t.Errorf("%d signatures for %d comment and reply calls", sg.calls.Load(),
			len(h.env.Requests("/api/comment/list/"))+len(h.env.Requests("/api/comment/list/reply/")))
	}
	for _, r := range h.env.Requests("/api/creator/item_list/") {
		if u, _ := url.Parse(r.URL); u.Query().Get("X-Gnarly") != "" {
			t.Fatal("the creator list was signed")
		}
	}
}

// The next check reads again only the posts whose comment count went up:
// the whole ranked list again (new comments anywhere), only the threads
// whose reply count grew, and a read that reached the end records the
// comments it saw, so the finalizer can mark a deleted one.
func TestCommentsRereadWhenCountGrows(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments}, &testSigner{})
	h.redeliver = true // every task twice: read once
	w := h.env.World
	acc := w.Accounts()[0]
	sc := task.ScopeFromRef("u:" + acc.Username)
	h.check("first", commonv1.CrawlMode_CRAWL_MODE_FULL, sc)

	// The two newest posts (within the first comment window) change: a
	// comment deleted and two added on one, two replies on a thread of the
	// other.
	var grown, threaded *fakett.Post
	var deleted, thread *fakett.Comment
	for _, p := range acc.Posts[:2] {
		for _, c := range p.Comments {
			if grown == nil && len(c.Replies) == 0 {
				grown, deleted = p, c
			}
		}
	}
	for _, p := range acc.Posts[:2] {
		if p == grown {
			continue
		}
		for _, c := range p.Comments {
			if thread == nil && len(c.Replies) > 1 {
				threaded, thread = p, c
			}
		}
	}
	if grown == nil || threaded == nil {
		t.Skip("the seeded world has no fitting posts")
	}
	w.DeleteComment(grown, deleted)
	w.AddComments(grown, 2)
	w.AddReplies(thread, 2)
	w.Advance(7 * time.Hour)

	st := h.check("second", commonv1.CrawlMode_CRAWL_MODE_INCREMENTAL, task.ScopeFromRef("u:"+acc.Username))
	if st.Counters["tasks_failed"] != 0 {
		t.Fatalf("counters %v", st.Counters)
	}
	read := postTasks(h, "second")
	if len(read) != 2 || read[grown.ID] == nil || read[threaded.ID] == nil {
		t.Fatalf("posts read again: %v, want %d and %d", keys(read), grown.ID, threaded.ID)
	}
	// Every top-level comment of both posts again (ranked: re-read whole),
	// and every reply of the grown thread; the unchanged threads only with
	// their inline reply.
	got := comments(h, "second")
	for _, p := range []*fakett.Post{grown, threaded} {
		for _, c := range p.Comments {
			if g, ok := got[c.ID]; !ok || g.Depth != 0 || g.GetReplyCount() != int64(len(c.Replies)) {
				t.Errorf("post %d: comment %d: %v", p.ID, c.ID, g)
			}
		}
	}
	for _, r := range thread.Replies {
		if g, ok := got[r.ID]; !ok || g.GetParentCommentId() != thread.ID {
			t.Errorf("reply %d of the grown thread: %v", r.ID, g)
		}
	}
	if _, ok := got[deleted.ID]; ok {
		t.Error("a deleted comment was published again")
	}
	if st.Counters["threads_spawned"] != 1 || st.Counters["threads_unchanged"] == 0 {
		t.Errorf("threads spawned %d (want 1, the grown one), unchanged %d", st.Counters["threads_spawned"], st.Counters["threads_unchanged"])
	}
	passes, _, err := h.d.Jobs.Passes(context.Background(), "second")
	if err != nil {
		t.Fatal(err)
	}
	if len(passes) != 2 {
		t.Fatalf("%d full passes recorded, want 2", len(passes))
	}
	seen, err := h.d.Jobs.Seen(context.Background(), "second", grown.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := seen[deleted.ID]; ok || len(seen) != len(grown.Comments) {
		t.Errorf("seen %d top-level comments (deleted one in: %v), want %d", len(seen), ok, len(grown.Comments))
	}
}

// The cap per post holds across continuations (one comment page a
// segment); a signer without a page now and then delays the read, which
// still ends; a read stopped at the cap is partial.
func TestCommentsCapAndSignerFailures(t *testing.T) {
	sg := &testSigner{failFirst: 2}
	h := commentHarness(t, tttest.Options{Faults: signedComments, Spec: fakett.Spec{Seed: 3, Accounts: 1, PostsPerAccount: 4,
		MaxComments: 45, MaxReplies: 5, PostSpacing: 20 * time.Hour}}, sg)
	h.d.Cfg.Crawler.YieldPages = 1
	h.d.Cfg.TT.Comments.MaxPerPost = 25
	h.d.Cfg.TT.Comments.IncludeReplies = false
	acc := h.env.World.Accounts()[0]
	st := h.check("capped", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	if st.Counters["tasks_failed"] != 0 || st.Counters["sign_errors"] != 2 {
		t.Fatalf("counters %v", st.Counters)
	}
	got := comments(h, "capped")
	states, _ := h.d.Jobs.Posts(context.Background(), "capped")
	state := map[int64]string{}
	for _, ps := range states {
		state[ps.PostID] = ps.State
	}
	for _, p := range acc.Posts {
		n, inline := 0, 0
		for _, c := range p.Comments {
			if len(c.Replies) > 0 {
				inline++
			}
		}
		for _, g := range got {
			if g.PostId == p.ID {
				n++
			}
		}
		total := len(p.Comments) + inline // what the pages hold
		switch {
		case total > 30 && (n < 25 || n > 30 || state[p.ID] != jobs.PostPartial):
			t.Errorf("post %d (%d on its pages): %d read, state %q; want the cap (25, to the page's end) and partial", p.ID, total, n, state[p.ID])
		case total <= 20 && n != total:
			t.Errorf("post %d: %d read of %d", p.ID, n, total)
		}
	}
}

// Without a signer (tt.signer.mode none) TikTok refuses the comment calls:
// the post tasks retry, then go to the dead letter queue, and the posts are
// marked for a whole read next time.
func TestCommentsUnsignedDeadLetter(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments, Spec: fakett.Spec{Seed: 4, Accounts: 1, PostsPerAccount: 2,
		MaxComments: 10, PostSpacing: 20 * time.Hour}}, nil)
	acc := h.env.World.Accounts()[0]
	st := h.check("unsigned", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	withComments := 0
	for _, p := range acc.Posts {
		if len(p.Comments) > 0 {
			withComments++
			if h.d.Ckpt.Incomplete(context.Background(), p.ID) == "" {
				t.Errorf("post %d not marked incomplete", p.ID)
			}
		}
	}
	dlq := records(h, topics.DLQ, "unsigned", func() *tkstaskv1.Task { return &tkstaskv1.Task{} })
	if int(st.Counters["tasks_failed"]) != withComments || len(dlq) != withComments || st.Counters["drift"] == 0 {
		t.Fatalf("%d dead letters, counters %v; want %d", len(dlq), st.Counters, withComments)
	}
	if len(comments(h, "unsigned")) != 0 {
		t.Fatal("comments published from refused calls")
	}
}

// With media on (D5's switch), every post's cover and one video rendition
// are queued for download; off (the default), none.
func TestMediaTasksOnlyWhenSwitchedOn(t *testing.T) {
	h := newHarness(t, tttest.Options{Spec: fakett.Spec{Seed: 5, Accounts: 1, PostsPerAccount: 5, PostSpacing: 20 * time.Hour}})
	h.d.Cfg.Limits.BackfillVideoPolicy = "sd"
	acc := h.env.World.Accounts()[0]
	h.check("media-off", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	if n := len(records(h, topics.TaskMedia, "media-off", func() *tkstaskv1.Task { return &tkstaskv1.Task{} })); n != 0 {
		t.Fatalf("%d media tasks with the switch off", n)
	}
	h.d.Cfg.TT.Media.Include = true
	h.check("media-on", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	media := records(h, topics.TaskMedia, "media-on", func() *tkstaskv1.Task { return &tkstaskv1.Task{} })
	videos, covers := map[int64]int{}, map[int64]int{}
	for _, m := range media {
		mm := m.GetMedia().GetMedia()
		// A video's task carries the reading identity's tt_chain_token (the
		// video hosts want it: T18); no other task does. Every task carries
		// the identity's user agent.
		token, ua := m.GetMedia().GetChainToken(), m.GetMedia().GetUserAgent()
		if ua == "" {
			t.Errorf("media task %s without a user agent", mm.MediaId)
		}
		switch mm.Kind {
		case ttv1.MediaKind_MEDIA_KIND_VIDEO:
			videos[mm.GetPostId()]++
			if !strings.HasPrefix(token, "chain-") {
				t.Errorf("video task of post %d carries token %q, want the identity's tt_chain_token", mm.GetPostId(), token)
			}
		case ttv1.MediaKind_MEDIA_KIND_COVER:
			covers[mm.GetPostId()]++
		}
		if mm.Kind != ttv1.MediaKind_MEDIA_KIND_VIDEO && token != "" {
			t.Errorf("%s task carries the cookie", mm.Kind)
		}
	}
	for _, p := range acc.Posts {
		if covers[p.ID] != 1 || (p.Kind == "video" && videos[p.ID] != 1) {
			t.Errorf("post %d (%s): %d covers, %d videos queued", p.ID, p.Kind, covers[p.ID], videos[p.ID])
		}
	}
}

// tt.media.max_age (owner D-052): a post's media files (here its cover and
// video) are queued only while the post is younger than the limit, from a
// full read too; the account's avatar (no post) whatever the limit.
func TestMediaMaxAge(t *testing.T) {
	h := newHarness(t, tttest.Options{Spec: fakett.Spec{Seed: 5, Accounts: 1, PostsPerAccount: 5, PostSpacing: 20 * time.Hour}})
	h.d.Cfg.Limits.BackfillVideoPolicy = "sd"
	h.d.Cfg.TT.Media.Include = true
	h.d.Cfg.TT.Media.MaxAge = 50 * time.Hour
	acc := h.env.World.Accounts()[0]
	h.check("max-age", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	videos, covers := map[int64]bool{}, map[int64]bool{}
	avatars := 0
	for _, m := range records(h, topics.TaskMedia, "max-age", func() *tkstaskv1.Task { return &tkstaskv1.Task{} }) {
		switch mm := m.GetMedia().GetMedia(); mm.Kind {
		case ttv1.MediaKind_MEDIA_KIND_VIDEO:
			videos[mm.GetPostId()] = true
		case ttv1.MediaKind_MEDIA_KIND_COVER:
			covers[mm.GetPostId()] = true
		case ttv1.MediaKind_MEDIA_KIND_AVATAR:
			avatars++
		}
	}
	young, old := 0, 0
	read := posts(h, "max-age")
	for _, p := range acc.Posts {
		age := h.env.World.Now.Sub(parse.IDTime(p.ID))
		// The readers are told of the files that never come, of those alone.
		never, named := read[p.ID].NeverFetched, []string{read[p.ID].CoverMediaId}
		if v := read[p.ID].VideoMediaId; v != "" {
			named = append(named, v)
		}
		for _, ph := range read[p.ID].Photos {
			named = append(named, ph.MediaId)
		}
		if age <= 50*time.Hour {
			named = nil
		}
		slices.Sort(never)
		slices.Sort(named)
		if !slices.Equal(never, named) {
			t.Errorf("post %d (%s old): %v said never to come, want %v", p.ID, age, never, named)
		}
		if age > 50*time.Hour {
			old++
			if covers[p.ID] || videos[p.ID] {
				t.Errorf("post %d (%s old): cover %v, video %v queued past max_age", p.ID, age, covers[p.ID], videos[p.ID])
			}
			continue
		}
		young++
		if !covers[p.ID] || (p.Kind == "video" && !videos[p.ID]) {
			t.Errorf("post %d (%s old, %s): cover %v, video %v; want both queued", p.ID, age, p.Kind, covers[p.ID], videos[p.ID])
		}
	}
	if young == 0 || old == 0 {
		t.Fatalf("%d young and %d old posts: the world does not test both sides", young, old)
	}
	if avatars == 0 {
		t.Error("no avatar queued: media of no post has no age limit")
	}
}

// tt.media.kinds: a kind left out is never queued, the others are; its
// metadata is still published. Every kind tt.v1 has is a name the setting
// takes.
func TestMediaKinds(t *testing.T) {
	for k := range ttv1.MediaKind_name {
		if mk := ttv1.MediaKind(k); mk != ttv1.MediaKind_MEDIA_KIND_UNSPECIFIED && !slices.Contains(config.MediaKinds, kindName(mk)) {
			t.Errorf("%s (%q) is not in config.MediaKinds", mk, kindName(mk))
		}
	}
	h := newHarness(t, tttest.Options{Spec: fakett.Spec{Seed: 5, Accounts: 1, PostsPerAccount: 5, PostSpacing: 20 * time.Hour}})
	h.d.Cfg.Limits.BackfillVideoPolicy = "sd"
	h.d.Cfg.TT.Media.Include = true
	h.d.Cfg.TT.Media.Kinds = slices.DeleteFunc(slices.Clone(config.MediaKinds), func(k string) bool { return k == "cover" })
	acc := h.env.World.Accounts()[0]
	h.check("kinds", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	var videos, covers int
	for _, m := range records(h, topics.TaskMedia, "kinds", func() *tkstaskv1.Task { return &tkstaskv1.Task{} }) {
		switch m.GetMedia().GetMedia().Kind {
		case ttv1.MediaKind_MEDIA_KIND_VIDEO:
			videos++
		case ttv1.MediaKind_MEDIA_KIND_COVER:
			covers++
		}
	}
	if covers != 0 || videos == 0 {
		t.Fatalf("%d cover and %d video tasks with cover left out of tt.media.kinds; want 0 and some", covers, videos)
	}
}

func keys[V any](m map[int64]V) []int64 {
	var out []int64
	for k := range m {
		out = append(out, k)
	}
	return out
}

// A post's page not served under the name the task carries (here the
// account was renamed after its list was read; a deleted post's page is
// another case) ends the read at once: no retries into the dead letter
// queue, no failed job; the post is marked for a whole read by the next
// check and its comments recorded as skipped.
func TestCommentsPageGone(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments, Spec: fakett.Spec{Seed: 6, Accounts: 1, PostsPerAccount: 2,
		MaxComments: 8, PostSpacing: 20 * time.Hour}}, &testSigner{})
	ctx := context.Background()
	w := h.env.World
	acc := w.Accounts()[0]
	p := acc.Posts[0]
	w.AddComments(p, 3)
	old := acc.Username
	w.Rename(acc, old+"_new")
	incr := commonv1.CrawlMode_CRAWL_MODE_INCREMENTAL
	root := task.NewAccount("gone", tkstaskv1.Lane_LANE_P1, incr, task.ScopeFromRef("u:"+old), task.DefaultLimits(h.d.Cfg.Limits, h.d.Cfg.TT, false))
	pt := task.NewPost(root, incr, &tkstaskv1.PostScope{PostId: p.ID, UserId: acc.UID, Username: old, CreatedAt: nowTS(p.Created),
		CommentCountSeen: p.CommentCount()})
	if err := h.d.spawn(ctx, pt); err != nil {
		t.Fatal(err)
	}
	st := h.drain("gone")
	if st.Counters["tasks_failed"] != 0 || st.Counters["comment_pages_gone"] != 1 {
		t.Fatalf("counters %v", st.Counters)
	}
	if h.d.Ckpt.Incomplete(ctx, p.ID) == "" {
		t.Error("post not marked for a whole read")
	}
	if n := len(records(h, topics.DLQ, "gone", func() *tkstaskv1.Task { return &tkstaskv1.Task{} })); n != 0 {
		t.Errorf("%d dead letters", n)
	}
	states, _ := h.d.Jobs.Posts(ctx, "gone")
	if len(states) != 1 || states[0].State != jobs.PostSkipped {
		t.Errorf("post states %+v, want skipped", states)
	}
}

// Commenters' profile pictures (owner D-097): with
// privacy.download_author_avatars, each comment and reply author's avatar
// is queued once per picture (its id from the picture's key), owned by the
// author, whether or not media downloads are on; pictures already stored
// are not queued again.
func TestCommenterAvatars(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments,
		Spec: fakett.Spec{Seed: 7, Accounts: 2, PostsPerAccount: 2, PostSpacing: 20 * time.Hour, MaxComments: 6}}, &testSigner{})
	accs := h.env.World.Accounts()
	avatars := func(job string, owner int64) map[int64]string {
		t.Helper()
		out := map[int64]string{}
		for _, m := range records(h, topics.TaskMedia, job, func() *tkstaskv1.Task { return &tkstaskv1.Task{} }) {
			if mm := m.GetMedia().GetMedia(); mm.Kind == ttv1.MediaKind_MEDIA_KIND_AVATAR && mm.GetUserId() != owner {
				if prev, ok := out[mm.GetUserId()]; ok && prev != mm.MediaId {
					t.Errorf("author %d: two pictures in one read", mm.GetUserId())
				}
				out[mm.GetUserId()] = mm.MediaId
			}
		}
		return out
	}
	h.check("avatars-off", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+accs[0].Username))
	if n := len(avatars("avatars-off", accs[0].UID)); n != 0 {
		t.Fatalf("%d commenter avatars with the switch off", n)
	}
	h.d.Cfg.Privacy.DownloadAuthorAvatars = true
	acc := accs[1]
	h.check("avatars-on", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	got := avatars("avatars-on", acc.UID)
	n := 0
	for _, p := range acc.Posts {
		for _, c := range p.Comments {
			if c.Author.UID == acc.UID {
				continue
			}
			n++
			if got[c.Author.UID] == "" {
				t.Errorf("commenter %d: no avatar queued", c.Author.UID)
			}
		}
	}
	if n == 0 {
		t.Skip("the seed made no commenters")
	}

	// A picture already stored is not queued again; a new one is.
	ctx := context.Background()
	author := &ttv1.Person{UserId: proto.Int64(9001), AvatarUrl: "https://p16.example/tos-avt/abc~tplv-x:100:100.jpeg?x-expires=1"}
	cbs := []parse.CommentBundle{{Comment: &ttv1.Comment{CommentId: 1, Author: author}}}
	queue := func() int64 {
		t.Helper()
		b := h.d.Producer.NewBatch()
		n, err := h.d.authorAvatars(ctx, b, &tkstaskv1.Task{JobId: "avatars-direct"}, emit.Source{JobID: "avatars-direct"}, cbs)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := queue(); n != 1 {
		t.Fatalf("a new picture: %d queued", n)
	}
	id := parse.AvatarMediaID(9001, author.AvatarUrl)
	if _, err := h.d.DB.Exec(ctx, `INSERT INTO media (media_id, source_media_id, kind, variant, status)
		VALUES ($1::uuid, $1, 'avatar', 'original', 'ready')`, id); err != nil {
		t.Fatal(err)
	}
	if n := queue(); n != 0 {
		t.Errorf("a stored picture queued again (%d)", n)
	}
	author.AvatarUrl = "https://p16.example/tos-avt/def~tplv-x:100:100.jpeg?x-expires=2"
	if n := queue(); n != 1 {
		t.Errorf("a changed picture: %d queued", n)
	}
}

// A comment list that says it is over well below TikTok's total is asked
// once more where it stopped: an early end is read on, a true one (TikTok
// counts comments it doesn't show, T15) is taken the second time.
func TestCommentsShortEndAskedAgain(t *testing.T) {
	const job = "comments-short"
	for _, c := range []struct {
		name    string
		early   bool
		hidden  int64
		outcome string
	}{{"early end", true, 0, "more"}, {"hidden comments", false, 30, "same"}} {
		t.Run(c.name, func(t *testing.T) {
			f := signedComments
			f.CommentsEndOnce, f.CommentsHidden = c.early, c.hidden
			h := commentHarness(t, tttest.Options{Faults: f}, &testSigner{})
			acc := h.env.World.Accounts()[0]
			before := rechecks(t, c.outcome)
			st := h.check(job, commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
			if st.Counters["tasks_failed"] != 0 {
				t.Fatalf("counters %v", st.Counters)
			}
			got := comments(h, job)
			long, calls := 0, map[string]int{}
			for _, p := range acc.Posts {
				if len(p.Comments) > 10 {
					long++
				}
				n := int64(0)
				for _, g := range got {
					if g.PostId == p.ID {
						n++
					}
				}
				// An end within the slack is taken as it is.
				if missing := p.CommentCount() - n; missing > shortMin && float64(missing) > shortBy*float64(p.CommentCount()) {
					t.Errorf("post %d: %d of %d comments published", p.ID, n, p.CommentCount())
				}
			}
			for _, r := range h.env.Requests("/api/comment/list/") {
				u, _ := url.Parse(r.URL)
				calls[u.Query().Get("aweme_id")+" "+u.Query().Get("cursor")]++
			}
			if long == 0 {
				t.Fatal("no post with more than a page of comments")
			}
			for k, n := range calls {
				if n > 2 {
					t.Errorf("post and offset %s asked %d times", k, n)
				}
			}
			if n := rechecks(t, c.outcome) - before; n == 0 {
				t.Errorf("no list counted as asked again with %q", c.outcome)
			}
		})
	}
}

func rechecks(t *testing.T, outcome string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.CommentEndRechecks.WithLabelValues(outcome).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

// A post marked incomplete (tksctl comments recheck) is read again by the
// next metrics walk though its count did not rise; the others are not.
func TestMarkedPostReadAgainByWalk(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments}, &testSigner{})
	ctx := context.Background()
	acc := h.env.World.Accounts()[0]
	h.check("marked-first", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	windows := h.d.Cfg.TT.Freshness.CommentWindows
	oldest := windows[len(windows)-1].MaxAge
	var post int64
	for _, p := range acc.Posts {
		if len(p.Comments) > 0 && h.env.World.Now.Sub(p.Created) > oldest {
			post = p.ID
			break
		}
	}
	if post == 0 {
		t.Fatal("no post past the comment windows with comments")
	}
	if err := h.d.Ckpt.MarkIncomplete(ctx, post); err != nil {
		t.Fatal(err)
	}
	before := len(h.env.Requests("/api/comment/list/"))
	h.check("marked-walk", commonv1.CrawlMode_CRAWL_MODE_REFRESH, task.ScopeFromRef("u:"+acc.Username))
	reqs := h.env.Requests("/api/comment/list/")[before:]
	if len(reqs) == 0 {
		t.Fatal("the marked post was not read again")
	}
	for _, r := range reqs {
		if u, _ := url.Parse(r.URL); u.Query().Get("aweme_id") != strconv.FormatInt(post, 10) {
			t.Errorf("another post read: %s", r.URL)
		}
	}
	if h.d.Ckpt.Incomplete(ctx, post) != "" {
		t.Error("the mark stayed after a whole read")
	}
}

// paces records the keys calls were paced by.
type paces struct {
	mu   sync.Mutex
	keys map[string]int
	rps  map[string]int
}

func (p *paces) Wait(_ context.Context, key string, rps int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keys[key]++
	p.rps[key] = rps
	return nil
}

// An account's reply calls have a pace apart from its comment calls, so a
// busy post's threads can't hold up the comments of the others.
func TestRepliesOwnPace(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments}, &testSigner{})
	p := &paces{keys: map[string]int{}, rps: map[string]int{}}
	h.d.Client.Limiter, h.d.Client.PageRPS = p, 2
	h.d.Cfg.TT.AccountRPSReplies = 4
	acc := h.env.World.Accounts()[0]
	h.check("paces", commonv1.CrawlMode_CRAWL_MODE_FULL, task.ScopeFromRef("u:"+acc.Username))
	key := "page:" + strconv.FormatInt(acc.UID, 10)
	replies := len(h.env.Requests("/api/comment/list/reply/"))
	if replies == 0 {
		t.Fatal("no reply calls")
	}
	if p.keys[key+":replies:p2"] != replies || p.keys[key] < len(h.env.Requests("/api/comment/list/")) {
		t.Errorf("paces %v for %d reply calls", p.keys, replies)
	}
	if p.rps[key+":replies:p2"] != 4 || p.rps[key] != 2 {
		t.Errorf("rates %v, want 4 for replies and 2 for comments", p.rps)
	}
	// The account's checks don't wait behind its backfill either.
	for _, l := range []tkstaskv1.Lane{tkstaskv1.Lane_LANE_P0, tkstaskv1.Lane_LANE_P1} {
		if commentBucket(l) == commentBucket(tkstaskv1.Lane_LANE_P2) || replyBucket(l) == replyBucket(tkstaskv1.Lane_LANE_P2) ||
			commentBucket(l) == replyBucket(l) {
			t.Errorf("lane %v: paces %q and %q", l, commentBucket(l), replyBucket(l))
		}
	}
}

// Only regular commenters' pictures are downloaded (owner D-195): three
// comments or replies, or two monitored accounts, this page's included. The
// others' metadata is published once and no file is queued.
func TestAvatarsOfRegularCommentersOnly(t *testing.T) {
	h := commentHarness(t, tttest.Options{Faults: signedComments}, &testSigner{})
	ctx := context.Background()
	h.d.Cfg.Privacy.AuthorAvatarsMinComments, h.d.Cfg.Privacy.AuthorAvatarsMinAccounts = 3, 2
	at := h.d.now().Truncate(time.Second)
	if _, err := ttstore.EnsurePartitions(ctx, h.d.DB, at, shared.PartitionWindow{MonthsBack: 3, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	stored := func(author, id, via int64, months int) {
		t.Helper()
		if _, err := h.d.DB.Exec(ctx, `INSERT INTO comments (post_created_at, post_id, comment_id, user_id, depth, author_key, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 1, $2, $3, 0, $4, '\x01', now(), now())`, at.AddDate(0, -months, 0), id, via, h.d.Emit.Key(author)); err != nil {
			t.Fatal(err)
		}
	}
	// Stored before: author 1 two comments, 2 one on another account, 3 one
	// on the same account, 4 the page's own comment; 5 none.
	stored(1, 101, 70, 0)
	stored(1, 102, 70, 2)
	stored(2, 201, 71, 1)
	stored(3, 301, 70, 0)
	stored(4, 401, 70, 0)
	comment := func(author, id int64) parse.CommentBundle {
		return parse.CommentBundle{Comment: &ttv1.Comment{CommentId: id, UserId: 70, Author: &ttv1.Person{UserId: proto.Int64(author),
			AvatarUrl: fmt.Sprintf("https://p16.example/tos-avt/a%d~tplv-x:100:100.jpeg?x-expires=1", author)}}}
	}
	page := []parse.CommentBundle{comment(1, 103), comment(2, 202), comment(3, 302), comment(4, 401), comment(5, 501),
		comment(6, 601), comment(6, 602), comment(6, 603)} // 6: three on this page
	run := func(job string) (queued, published []int64) {
		t.Helper()
		b := h.d.Producer.NewBatch()
		if _, err := h.d.authorAvatars(ctx, b, &tkstaskv1.Task{JobId: job}, emit.Source{JobID: job}, page); err != nil {
			t.Fatal(err)
		}
		if err := b.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		// The harness reads records while it drains: a check moves them.
		h.check(job+"-drain", commonv1.CrawlMode_CRAWL_MODE_INCREMENTAL, task.ScopeFromRef("u:"+h.env.World.Accounts()[0].Username))
		for _, r := range records(h, topics.TaskMedia, job, func() *tkstaskv1.Task { return &tkstaskv1.Task{} }) {
			queued = append(queued, r.GetMedia().GetMedia().GetUserId())
		}
		for _, m := range records(h, topics.Media, job, func() *ttv1.Media { return &ttv1.Media{} }) {
			published = append(published, m.GetUserId())
		}
		slices.Sort(queued)
		slices.Sort(published)
		return queued, published
	}
	queued, published := run("regulars")
	if want := []int64{1, 2, 6}; !slices.Equal(queued, want) {
		t.Errorf("queued %v, want %v", queued, want)
	}
	if want := []int64{1, 2, 3, 4, 5, 6}; !slices.Equal(published, want) {
		t.Errorf("metadata %v, want %v", published, want)
	}
	// Metadata stored: not published again for those left out; one who
	// comments a third time is queued.
	for _, cb := range page[2:5] {
		a := cb.Comment.Author
		if _, err := h.d.DB.Exec(ctx, `INSERT INTO media (media_id, source_media_id, kind, variant) VALUES ($1::uuid, $1, 'avatar', 'original')`,
			parse.AvatarMediaID(a.GetUserId(), a.AvatarUrl)); err != nil {
			t.Fatal(err)
		}
	}
	stored(3, 303, 70, 1)
	queued, published = run("regulars-again")
	if want := []int64{1, 2, 3, 6}; !slices.Equal(queued, want) || !slices.Equal(published, want) {
		t.Errorf("again: queued %v, metadata %v, want %v", queued, published, want)
	}
	// Off: everyone's.
	h.d.Cfg.Privacy.AuthorAvatarsMinComments = 0
	if queued, _ = run("everyone"); len(queued) != 6 {
		t.Errorf("off: queued %v, want all 6", queued)
	}
}
