package stage

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/session"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/parse"
)

// Posts that are no longer public (docs/tiktok/discovery-plan.md §17).
//
// A full page of the creator list holds every post between its oldest one
// and the cursor it was asked with (the newest posts older than the cursor,
// newest first: C2, C3). A stored visible post of the account dated strictly
// inside that span that the page did not return is a candidate. One read of
// its page by plain HTTP decides: the page shows the post (it is refreshed
// from the page), or answers a statusCode that means the post is not public
// (it is published as unavailable, with the code and the exit's region), or
// one about the account, or one not known (nothing is marked). A logged-out
// reader cannot tell a deletion from a post made private or removed, so a
// post is never "deleted", and nothing is (D8).
//
// Guards: a page with fewer than tt.posts.unavailable.min_page_posts marks
// nothing (0, in production: every page is compared, since an account that
// posts less than that in the week a page covers was never checked); more candidates on one page than max_per_page is a
// reading problem, and none is checked (with check_crowded, on in production
// since the owner's D-168, they are, on other free exits too, until one is
// still public: an account can remove many posts at once); an account that is private, banned
// or gone ends the check before any page is compared, so its posts keep
// their status; a check reads at most max_checks post pages. Only visible
// posts are candidates, so an unavailable post is not read again, until a
// list returns it and it is visible again.

// Results of a candidate (the post_vanish_total metric, and the task's
// counters as "vanish_<result>").
const (
	VanishUnavailable    = "unavailable"
	VanishVisible        = "visible"
	VanishAccount        = "account"
	VanishUnknownCode    = "unknown_code"
	VanishReadingProblem = "reading_problem"
	VanishDeferred       = "deferred"
	VanishError          = "error"
	// VanishRegion: the post is locked for viewers from the exit's country.
	VanishRegion = "region_locked"
	// VanishNoAnswer: the page loaded, with neither the post nor a code (a
	// photo post's page is such a shell: T19).
	VanishNoAnswer = "no_answer"
	// VanishAsked: its page was read lately and did not settle it.
	VanishAsked = "asked_lately"
)

// vanish is one segment's state: every post id the walk's pages returned
// (a stored post is not a candidate once any page returned it), and the
// post pages read so far.
type vanish struct {
	seen   map[int64]bool
	checks int
	// stopped: a post page was refused, or no exit can load one now; the
	// segment checks no more.
	stopped bool
	// until bounds a crowded page's checks, well inside the task's lease.
	until time.Time
}

// publicWait is how many times longer than tt.posts.unavailable.
// ask_again_after a post the list hides but its page still shows waits.
const publicWait = 7

// crowdedFor is how long one segment reads the pages of an account that
// removed many posts.
const crowdedFor = 45 * time.Second

// candidate is a stored post a page did not return.
type candidate struct {
	postID  int64
	created time.Time
	seen    time.Time
	photo   bool
	checkpoint.Missing
}

func vanishResult(c map[string]int64, result string, n int) {
	if n <= 0 {
		return
	}
	metrics.PostVanish.WithLabelValues(result).Add(float64(n))
	c["vanish_"+result] += int64(n)
}

// span is the time a list page stands for, in ms: from the next page's
// cursor to its own. A page covers about a week before its cursor; one
// without older posts moves the walk back a week, and those days count as
// covered too. last: the list ended here, so nothing older is listed.
type span struct {
	from, to int64
	last     bool
}

// vanished compares a list page with the account's
// stored posts in the span it covers, and checks the candidates. Only a
// failure to read the store is returned; a post page that fails marks
// nothing.
func (s *AccountStage) vanished(ctx context.Context, b *kafka.Batch, t *tkstaskv1.Task, sc *tkstaskv1.AccountScope, id *session.Identity,
	v *vanish, res parse.PostListResult, sp span, edgeIDs []int64, c map[string]int64) error {
	d := s.D
	cfg := d.Cfg.TT.Posts.Unavailable
	for _, pb := range res.Posts {
		v.seen[pb.Post.PostId] = true
	}
	for _, pid := range edgeIDs {
		v.seen[pid] = true
	}
	if !cfg.Enabled || d.DB == nil || sc.UserId == 0 || len(res.Posts) < cfg.MinPagePosts {
		return nil
	}
	// Strictly inside the span: posts at the oldest post's second may be on
	// the next page, and those at the cursor's second on the one before.
	lo, hi := time.Unix(sp.from/1000, 0), time.Unix(sp.to/1000, 0)
	if sp.last && cfg.MinPagePosts == 0 {
		lo = time.Unix(0, 0)
	}
	if !lo.Before(hi) {
		return nil
	}
	rows, err := d.DB.Query(ctx, `SELECT post_id, created_at, last_seen_at, kind = 'photo' FROM posts
		WHERE user_id = $1 AND created_at > $2 AND created_at < $3 AND status = 'visible'
		ORDER BY created_at DESC`, sc.UserId, lo, hi)
	if err != nil {
		return err
	}
	var cands []candidate
	for rows.Next() {
		var k candidate
		if err := rows.Scan(&k.postID, &k.created, &k.seen, &k.photo); err != nil {
			rows.Close()
			return err
		}
		if !v.seen[k.postID] {
			cands = append(cands, k)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(cands) == 0 {
		return nil
	}
	crowded := len(cands) > cfg.MaxPerPage
	if crowded && !cfg.CheckCrowded {
		slog.Warn("account: many stored posts missing from one list page; treated as a reading problem",
			"user_id", sc.UserId, "missing", len(cands), "page_posts", len(res.Posts))
		vanishResult(c, VanishReadingProblem, len(cands))
		return nil
	}
	lastSeen := map[int64]time.Time{}
	for _, k := range cands {
		lastSeen[k.postID] = k.seen
	}
	known, err := d.Ckpt.MissingPosts(ctx, sc.UserId, t.JobId, d.now(), lastSeen)
	if err != nil {
		slog.Warn("account: missing posts' state", "err", err) // each counts from now
	}
	most := cfg.MaxChecks
	if crowded {
		most = max(most, cfg.MaxChecksCrowded)
		if v.until.IsZero() {
			v.until = time.Now().Add(crowdedFor)
		}
	}
	// A list that leaves out posts still public is a reading problem: the
	// rest of a crowded page is not asked for.
	public := func(rest int) {
		slog.Warn("account: a list page left out many stored posts, one still public; treated as a reading problem",
			"user_id", sc.UserId, "missing", len(cands), "page_posts", len(res.Posts))
		vanishResult(c, VanishReadingProblem, rest)
	}
	var ask []candidate
	for i, k := range cands {
		k.Missing = known[k.postID]
		if k.Since.IsZero() {
			k.Since = d.now()
		}
		wait := cfg.AskAgainAfter
		if k.Public {
			wait *= publicWait
		}
		if !k.Asked.IsZero() && d.now().Sub(k.Asked) < wait {
			if crowded && k.Public {
				public(len(cands) - i)
				return nil
			}
			vanishResult(c, VanishAsked, 1)
			continue
		}
		ask = append(ask, k)
	}
	asked := 0
	putOff := func(rest int) {
		vanishResult(c, VanishDeferred, rest)
		if crowded && asked > 0 {
			// Some were settled and more are left: the walk does not
			// count, so the account's next check walks again.
			c["vanish_left"] += int64(rest)
		}
	}
	for i, k := range ask {
		if v.stopped || v.checks >= most || sc.Username == "" || (crowded && time.Now().After(v.until)) {
			putOff(len(ask) - i)
			return nil
		}
		var giveBack func()
		if cfg.PerHour > 0 {
			ok, back, err := d.Ckpt.TakeMissingCheck(ctx, cfg.PerHour, time.Now())
			if err != nil || !ok {
				v.stopped = true
				putOff(len(ask) - i)
				return nil
			}
			giveBack = back
		}
		v.checks++
		result := s.confirm(ctx, b, t, sc, id, v, k, c)
		if result == VanishDeferred && giveBack != nil {
			giveBack()
		}
		vanishResult(c, result, 1)
		switch result {
		case VanishUnavailable:
			asked++
			_ = d.Ckpt.DropMissing(ctx, sc.UserId, k.postID)
		case VanishVisible, VanishUnknownCode, VanishAccount, VanishNoAnswer:
			asked++
			_ = d.Ckpt.SetMissing(ctx, sc.UserId, k.postID, checkpoint.Missing{Since: k.Since, Asked: d.now(), Public: result == VanishVisible})
		}
		if result == VanishRegion {
			// Known to be there: asked for as seldom as one still public,
			// but no sign that the list hides posts.
			asked++
			_ = d.Ckpt.SetMissing(ctx, sc.UserId, k.postID, checkpoint.Missing{Since: k.Since, Asked: d.now().Add((publicWait - 1) * cfg.AskAgainAfter)})
		}
		if crowded && result == VanishVisible {
			public(len(ask) - i - 1)
			return nil
		}
		if result == VanishAccount {
			v.stopped = true // the account's posts keep their status
		}
	}
	return nil
}

// loadPost loads a missing post's page on the walk's identity or, while its
// exit paces its page loads, on another whose exit can load one now. It
// returns the region of the exit that answered.
func (s *AccountStage) loadPost(ctx context.Context, t *tkstaskv1.Task, id *session.Identity, page string) (*session.PageLoad, string, error) {
	d := s.D
	pl, err := d.Loader.Load(ctx, id, page)
	if !errors.Is(err, session.ErrPaced) {
		return pl, id.Tokens()["region"], err
	}
	other, aerr := d.Pool.TryAcquireForPageLoad(ctx, d.tierFor("list", t.Stalls))
	if aerr != nil {
		return nil, "", err
	}
	defer d.Pool.Release(other)
	pl, err = d.Loader.Load(ctx, other, page)
	return pl, other.Tokens()["region"], err
}

// emptyWindow is less than the time a list page covers (about a week before
// its cursor), so a post in it should have been on the page.
const emptyWindow = 6 * 24 * time.Hour

// emptyPage counts a list page without a post, by whether the store holds
// visible posts in the time it covers.
func (s *AccountStage) emptyPage(ctx context.Context, userID, cursor int64) {
	if s.D.DB == nil || userID == 0 {
		return
	}
	hi := time.UnixMilli(cursor)
	var posts bool
	if err := s.D.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM posts WHERE user_id = $1 AND created_at > $2 AND created_at < $3
		AND status = 'visible')`, userID, hi.Add(-emptyWindow), hi).Scan(&posts); err != nil {
		slog.Debug("account: empty page", "err", err)
		return
	}
	stored := "none"
	if posts {
		stored = "posts"
	}
	metrics.ListEmpties.WithLabelValues(stored).Inc()
}

// confirm reads a candidate's page and publishes what it shows.
func (s *AccountStage) confirm(ctx context.Context, b *kafka.Batch, t *tkstaskv1.Task, sc *tkstaskv1.AccountScope, id *session.Identity,
	v *vanish, k candidate, c map[string]int64) string {
	d := s.D
	cfg := d.Cfg.TT.Posts.Unavailable
	pl, region, err := s.loadPost(ctx, t, id, postURL(id, sc.Username, k.postID, k.photo))
	if errors.Is(err, session.ErrPaced) || errors.Is(err, session.ErrExitPaused) {
		v.stopped = true
		return VanishDeferred
	}
	d.observeLoad(id, pl, err, t.Lane)
	c["requests"]++
	if pl != nil {
		c["wire_bytes"] += pl.Bytes
	}
	if err != nil {
		if pl == nil || pl.Class != detect.ContentUnavailable {
			v.stopped = pl != nil && pl.Class != detect.OK
			return VanishError
		}
	}
	switch pl.Class {
	case detect.OK, detect.ContentUnavailable:
	default:
		// A wall or a challenge: the identity is in trouble, not the post.
		v.stopped = true
		return VanishError
	}
	res, _ := parse.PostPage(pl.HTML, parse.Options{AuthorKey: d.Emit.Key, Query: "post_page"})
	src := emit.Source{JobID: t.JobId, Query: "post_page", ParserVersion: parse.Version, Mode: t.Mode, Region: strings.ToUpper(region)}
	switch code := res.StatusCode; {
	case res.Post != nil && res.Post.Post.PostId == k.postID && res.Post.Post.UserId == sc.UserId:
		// Still served: the list missed it. Its page refreshes it (a post
		// made private this way is stored as private).
		res.Post.Post.NeverFetched = d.neverFetched(t, res.Post.Media, false)
		if err := d.Emit.Post(ctx, b, src, res.Post.Post); err != nil {
			return VanishError
		}
		if err := d.Emit.Music(ctx, b, src, res.Post.Music); err != nil {
			return VanishError
		}
		return VanishVisible
	case res.Post != nil:
		return VanishError // another post or account: never stored under this one
	case code != 0 && slices.Contains(cfg.Codes, code):
		if err := d.Emit.PostUnavailable(ctx, b, src, k.postID, sc.UserId, k.created, k.Since, code, region); err != nil {
			return VanishError
		}
		return VanishUnavailable
	case code != 0 && slices.Contains(cfg.AccountCodes, code):
		return VanishAccount
	case code != 0 && slices.Contains(cfg.RegionCodes, code):
		return VanishRegion
	case code != 0:
		// Not known to mean a post that is gone (T34): nothing is marked,
		// and the code goes on the owner's next probe list.
		slog.Info("account: post page answered a statusCode not known to mean a post that is not public",
			"code", strconv.FormatInt(code, 10))
		return VanishUnknownCode
	default:
		slog.Info("account: a missing post's page holds neither the post nor a code", "photo", k.photo)
		return VanishNoAnswer
	}
}
