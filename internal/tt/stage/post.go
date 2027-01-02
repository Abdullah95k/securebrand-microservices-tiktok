package stage

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/graphql"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/session"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/parse"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/topics"
)

// The comment operations. Both need TikTok's signature (C2, C3): their
// variants are labelled "-signed", so the client's signer has a browser
// page sign each call (build brief D11, G1).
const (
	commentsQuery = "comments"
	repliesQuery  = "replies"
)

// PostStage reads a post's top-level comments, with the replies TikTok
// quotes inline, and spawns a thread task for each comment whose replies
// need their own reads. TikTok serves comments in its ranking order (T13),
// so every read starts at the first page and goes to the end or to the cap
// per post (limits.max_comments_per_post, across continuations): what is
// new is upserted, like and reply counts are updated, and a read that
// reached the end feeds deletion detection (ADR 0007 §5).
type PostStage struct{ D *Deps }

func (s *PostStage) Run(ctx context.Context, t *tkstaskv1.Task) Outcome {
	d := s.D
	// yield_after counts from here: with the wait for an identity, the
	// task stays well inside its lease (crawler.lease_ttl; fbs ad5ad88).
	started := time.Now()
	sc := t.GetPost()
	c := map[string]int64{}
	if sc == nil {
		return Outcome{Result: Fail, Reason: "post task without post scope"}
	}
	if sc.Username == "" {
		return Outcome{Result: Fail, Reason: "post task without the account's username"}
	}
	id, err := d.identity(ctx, "comments", t.Stalls)
	if err != nil {
		return noIdentity(t, err, c)
	}
	defer d.Pool.Release(id)
	page := postURL(id, sc.Username, sc.PostId, sc.Photo)
	if out, stop := d.ensurePage(ctx, t, id, page, c); stop {
		return out
	}

	st, saved, err := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
	if err != nil {
		return retry(t, "", "30s", "checkpoint: "+err.Error(), c)
	}
	d.adoptIncomplete(ctx, t, sc, st)
	st.Resume(c)
	if st.Cursor == "" {
		st.Cursor = t.Cursor
	}
	if !saved {
		// The stream's earlier segments' comments come with the task, so
		// the cap is per post.
		st.ItemsSeen = sc.ItemsSeen
	}
	q, _ := d.Client.Registry.Get(commentsQuery)
	src := emit.Source{JobID: t.JobId, Query: commentsQuery, Variant: q.DocID, ParserVersion: parse.Version, Mode: t.Mode, Region: regionOf(id)}
	cc := parse.CommentContext{PostID: sc.PostId, UserID: sc.UserId, PostCreatedAt: sc.CreatedAt}
	popt := parse.Options{AuthorKey: d.Emit.Key, Query: commentsQuery, Variant: q.DocID}

	if light(t.Limits) {
		return s.look(ctx, t, id, page, src, cc, popt, c)
	}
	pass, err := d.fullPass(ctx, t, &st)
	if err != nil {
		return retry(t, st.Cursor, "30s", "full pass: "+err.Error(), c)
	}

	finished, exhausted, stuck := false, false, false
	for !finished {
		if kafka.IsDraining(ctx) || st.Pages >= d.Cfg.Crawler.YieldPages || time.Since(started) > d.Cfg.Crawler.YieldAfter {
			break
		}
		if d.Jobs.Cancelled(ctx, t.JobId) {
			_ = d.Ckpt.ReleasePostRead(ctx, sc.PostId, t.JobId) // the next check may read it
			return done(map[string]int64{"cancelled": 1})
		}
		cursor := offset(st.Cursor)
		res, out, stop := s.page(ctx, t, id, page, cursor, d.Cfg.TT.CommentsPageSize, st.Cursor, cc, popt, c)
		if stop {
			return out
		}

		b := d.Producer.NewBatch()
		if err := emitComments(ctx, d, b, t, src, res, &st, c); err != nil {
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		threads := s.threads(ctx, t, sc, res.Threads, c)
		if err := b.Wait(ctx); err != nil {
			return retry(t, st.Cursor, "30s", "produce: "+err.Error(), c)
		}
		if err := d.spawn(ctx, threads...); err != nil {
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		if pass {
			if err := d.Jobs.AddSeen(ctx, t.JobId, sc.PostId, topLevelSeen(res)); err != nil {
				return retry(t, st.Cursor, "30s", "seen: "+err.Error(), c)
			}
		}
		c["threads_spawned"] += int64(len(threads))
		st.Pages++
		tally := d.listTally(ctx, t, res, cursor)
		capped := t.Limits.GetMaxCommentsPerPost() > 0 && st.ItemsSeen >= t.Limits.GetMaxCommentsPerPost()
		switch {
		case !res.HasMore:
			finished, exhausted = true, true
		case capped:
			finished = true
		case res.Cursor <= cursor:
			// More said, but the offset did not move: a loop.
			finished, stuck = true, true
		default:
			st.Cursor = strconv.FormatInt(res.Cursor, 10)
		}
		again := exhausted && !capped && endsShort(tally) && d.Ckpt.AskedAgain(ctx, t.LineageId, tally.Listed) == nil
		if again {
			st.Cursor = strconv.FormatInt(max(res.Cursor, cursor+res.Listed), 10)
		}
		if err := d.saveCkpt(ctx, t, st, c); err != nil {
			slog.Warn("post: checkpoint save failed", "err", err)
		}
		if again {
			// The end may be this answer's, not the list's: ask once more
			// where it stopped, with the next free identity.
			o := retry(t, st.Cursor, "30s", "comment list ended short of its total", c)
			o.Waiting = true
			return o
		}
		if finished {
			d.listEnd(ctx, t, tally, res, stuck, capped)
		}
	}
	c["comment_pages"] += int64(st.Pages)
	if !finished {
		next := task.Continuation(t, st.Cursor)
		next.GetPost().ItemsSeen = st.ItemsSeen
		metrics.TaskYields.WithLabelValues("post").Inc()
		return Outcome{Result: Continue, Next: next, Counters: c}
	}

	if pass && exhausted {
		if err := d.Jobs.EndPass(ctx, t.JobId, t.LineageId, sc.PostId, sc.CreatedAt.AsTime(), sc.CommentCountSeen); err != nil {
			return retry(t, st.Cursor, "30s", "full pass: "+err.Error(), c)
		}
	}
	d.recordLeftOut(t, c, st.ItemsSeen)
	state := jobs.PostComplete
	switch {
	case stuck:
		state = jobs.PostTruncated
		c["comments_stuck"]++
	case !exhausted:
		state = jobs.PostPartial
		c["comments_capped"]++
	}
	_ = d.Jobs.UpdatePostState(ctx, t.JobId, sc.PostId, state)
	metrics.CommentReads.WithLabelValues("post", state).Inc()
	prev, _ := d.Ckpt.GetPost(ctx, sc.PostId)
	newest := max(prev.NewestComment, st.NewestSeenUnix)
	// Reported is the post's comment count this read was planned on: the
	// account stage reads the post again once the count goes past it.
	_ = d.Ckpt.SetPost(ctx, sc.PostId, checkpoint.PostCache{Reported: sc.CommentCountSeen, NewestComment: newest,
		ThreadsComplete: !stuck, ReadAt: d.now().Unix()})
	if sc.IncompleteMark != "" && exhausted {
		_ = d.Ckpt.ClearIncomplete(ctx, sc.PostId, sc.IncompleteMark)
	}
	_ = d.Ckpt.ReleasePostRead(ctx, sc.PostId, t.JobId)
	return done(c)
}

// page reads one page of a post's comment list from cursor. A failure is
// retried from resume. stop ends the task with out.
func (s *PostStage) page(ctx context.Context, t *tkstaskv1.Task, id *session.Identity, page string, cursor int64, size int, resume string,
	cc parse.CommentContext, popt parse.Options, c map[string]int64) (res parse.CommentsResult, out Outcome, stop bool) {
	d := s.D
	var none parse.CommentsResult
	resp, err := d.Client.Do(ctx, id, graphql.Request{Query: commentsQuery,
		Vars:   map[string]any{"item_id": cc.PostID, "count": size, "cursor": cursor},
		PageID: cc.UserID, PageBucket: commentBucket(t.Lane), Fast: t.Lane == tkstaskv1.Lane_LANE_P0, Lane: topics.LaneName(t.Lane), Referer: page})
	c["requests"]++
	if err != nil {
		return none, requestFailed(t, resume, err, c), true
	}
	c["wire_bytes"] += resp.BytesIn + resp.BytesOut
	if resp.Class != detect.OK {
		return none, respOutcome(t, resp, resume, c), true
	}
	res, rep := parse.Comments(resp.Body, cc, popt)
	d.Client.Parsed(resp, rep.OK())
	for _, f := range rep.Optional {
		metrics.ParseMissingField.WithLabelValues(commentsQuery, f).Inc()
	}
	if !rep.OK() {
		metrics.ParseTotal.WithLabelValues(commentsQuery, strconv.Itoa(parse.Version), "drift").Inc()
		return none, classOutcome(t, detect.SchemaDrift, fmt.Sprint(rep.Missing), resume, c), true
	}
	metrics.ParseTotal.WithLabelValues(commentsQuery, strconv.Itoa(parse.Version), "ok").Inc()
	for k, n := range res.Dropped {
		c["dropped_"+k] += int64(n)
	}
	return res, Outcome{}, false
}

// shortBy is how far below TikTok's total a list's end may be before it is
// asked for again: more than this share and more than shortMin comments.
// TikTok also counts comments it does not show (T15), so most lists end a
// little short.
const (
	shortBy  = 0.1
	shortMin = 5
)

// listTally adds a page of the comment list to the read's tally. Its loss
// only costs the measurement and the second look at a short end.
func (d *Deps) listTally(ctx context.Context, t *tkstaskv1.Task, res parse.CommentsResult, cursor int64) checkpoint.ListTally {
	page := checkpoint.ListTally{Advanced: max(res.Cursor-cursor, 0), Listed: res.Listed,
		// An answer without a total: the count the read was planned on.
		Total: cmp.Or(res.Total, t.GetPost().GetCommentCountSeen())}
	if !res.HasMore {
		page.Advanced = res.Listed // the last page's offset says nothing
	}
	for _, th := range res.Threads {
		page.Replies += th.ReplyCount
	}
	var ids []int64
	for _, cb := range res.Comments {
		if cb.Comment.Depth == 0 {
			ids = append(ids, cb.Comment.CommentId)
		}
	}
	tally, err := d.Ckpt.AddList(ctx, t.LineageId, page, ids)
	if err != nil {
		slog.Debug("post: comment list tally", "err", err)
		return checkpoint.ListTally{}
	}
	return tally
}

// endsShort reports whether a list's end is to be asked for once more.
func endsShort(l checkpoint.ListTally) bool {
	missing := l.Total - l.Covered()
	return !l.Asked && missing > shortMin && float64(missing) > shortBy*float64(l.Total)
}

// listEnd counts how whole a finished list was.
func (d *Deps) listEnd(ctx context.Context, t *tkstaskv1.Task, l checkpoint.ListTally, last parse.CommentsResult, stuck, capped bool) {
	defer d.Ckpt.DropList(ctx, t.LineageId)
	if l.Asked {
		outcome := "same"
		if l.Listed > l.AskedAt {
			outcome = "more"
		}
		metrics.CommentEndRechecks.WithLabelValues(outcome).Inc()
	}
	if capped || l.Total <= 0 {
		return
	}
	size, end, reached := "under_100", "flag", "90_up"
	if l.Total >= 100 {
		size = "100_up"
	}
	switch {
	case stuck:
		end = "stuck"
	case last.Listed == 0:
		end = "empty"
	}
	switch share := float64(l.Covered()) / float64(l.Total); {
	case share < 0.5:
		reached = "under_50"
	case share < 0.8:
		reached = "50_80"
	case share < 0.9:
		reached = "80_90"
	}
	metrics.CommentListReads.WithLabelValues(size, end, reached).Inc()
	for kind, n := range map[string]int64{"advanced": l.Advanced, "listed": l.Listed, "unique": l.Unique, "covered": l.Covered(), "total": l.Total} {
		metrics.CommentListPositions.WithLabelValues(size, kind).Add(float64(n))
	}
}

// ensurePage gives an identity without page values (device id and the
// rest) its values from the post's page. stop ends the task with out.
func (d *Deps) ensurePage(ctx context.Context, t *tkstaskv1.Task, id *session.Identity, page string, c map[string]int64) (Outcome, bool) {
	if id.Bootstrapped() {
		return Outcome{}, false
	}
	pl, err := d.Loader.Bootstrap(ctx, id, page)
	if errors.Is(err, session.ErrPaced) || errors.Is(err, session.ErrExitPaused) {
		return pacedRetry(t, t.Cursor, err, c), true
	}
	d.observeLoad(id, pl, err, t.Lane)
	c["requests"]++
	if pl != nil {
		c["wire_bytes"] += pl.Bytes
	}
	if err != nil {
		if pl != nil && pl.Class == detect.ContentUnavailable {
			return d.pageGone(ctx, t, pl.Reason, c), true
		}
		if pl != nil && pl.Class != detect.OK {
			return classOutcome(t, pl.Class, pl.Reason, t.Cursor, c), true
		}
		c["transport_errors"]++
		return retry(t, t.Cursor, "30s", "bootstrap: "+err.Error(), c), true
	}
	return Outcome{}, false
}

// pageGone ends a comment or reply read whose post page is not served
// under the account's name the task carries: the post was deleted or made
// private, or the account was renamed after its list was read (the soak
// found it: fakett answers an old name's post page 404; TikTok's answer is
// T37). The same page again cannot help, so the read stops at once instead
// of retrying into the dead letter queue: the post is marked for a whole
// read by the next check, which carries the account's name then and finds
// the post's status, and the job is not failed for it. A post read records
// its comments as skipped.
func (d *Deps) pageGone(ctx context.Context, t *tkstaskv1.Task, reason string, c map[string]int64) Outcome {
	kind, post := "thread", t.GetThread().GetPostId()
	if t.Kind == tkstaskv1.Kind_KIND_POST {
		kind, post = "post", t.GetPost().GetPostId()
		_ = d.Jobs.UpdatePostState(ctx, t.JobId, post, jobs.PostSkipped)
		_ = d.Ckpt.ReleasePostRead(ctx, post, t.JobId)
	}
	c["comment_pages_gone"]++
	if err := d.Ckpt.MarkIncomplete(ctx, post); err != nil {
		return retry(t, t.Cursor, "30s", "incomplete mark: "+err.Error(), c)
	}
	metrics.CommentReads.WithLabelValues(kind, "page_gone").Inc()
	slog.Info("comments: post page not served; read again by the next check", "kind", kind, "job", t.JobId, "post", post, "reason", reason)
	return done(c)
}

// requestFailed retries a call that got no answer: the signer had no page
// or failed (not the task's doing: it waits like a task without an exit),
// or the request did not get through.
func requestFailed(t *tkstaskv1.Task, cursor string, err error, c map[string]int64) Outcome {
	if errors.Is(err, graphql.ErrSign) {
		c["sign_errors"]++
		o := retry(t, cursor, "30s", err.Error(), c)
		o.Waiting = true
		return o
	}
	c["transport_errors"]++
	return retry(t, cursor, "30s", err.Error(), c)
}

// fullPass reports whether this segment belongs to a full read of a post
// read before, whose seen comment ids let the finalizer mark the stored
// ones that are gone (fbs chapter 4 §11; ADR 0007 §5). Only a stream that
// starts at the first page begins a pass; its later segments and retries
// follow that decision.
func (d *Deps) fullPass(ctx context.Context, t *tkstaskv1.Task, st *checkpoint.State) (bool, error) {
	sc := t.GetPost()
	if !d.Cfg.Scheduler.PostRefresh.DetectDeletions || t.JobId == "" || t.Mode != commonv1.CrawlMode_CRAWL_MODE_FULL {
		return false, nil
	}
	if t.Seq == 0 && st.Pages == 0 && st.Cursor == "" {
		if _, known := d.Ckpt.GetPost(ctx, sc.PostId); known {
			return true, d.Jobs.BeginPass(ctx, t.JobId, t.LineageId, sc.PostId, d.now())
		}
	}
	return d.Jobs.InPass(ctx, t.JobId, t.LineageId)
}

// adoptIncomplete takes the post's incomplete mark (a reply thread lost
// since its last whole read) on a read's first segment: the read then
// re-reads every thread, and clears the mark once it read the post whole.
// A retry of a read under way keeps its own decision.
func (d *Deps) adoptIncomplete(ctx context.Context, t *tkstaskv1.Task, sc *tkstaskv1.PostScope, st checkpoint.State) {
	if t.Seq != 0 || sc.IncompleteMark != "" || st.Pages != 0 || st.Cursor != "" || t.Cursor != "" {
		return
	}
	sc.IncompleteMark = d.Ckpt.Incomplete(ctx, sc.PostId)
}

// threads returns the thread tasks of a page's comments: those with more
// replies than the page quoted inline, unless the thread was read whole
// before with as many replies (the post's incomplete mark re-reads them
// all). A thread the inline replies cover is done.
func (s *PostStage) threads(ctx context.Context, t *tkstaskv1.Task, sc *tkstaskv1.PostScope, refs []parse.ThreadRef, c map[string]int64) []*tkstaskv1.Task {
	d := s.D
	if !t.Limits.GetIncludeReplies() {
		return nil
	}
	kept := 0
	if recorded(t.Limits) {
		// The largest first: a look would take only so many.
		refs, kept = largest(refs), int(c["threads_kept"])
	}
	// After a light look every thread is read again: its replies went out
	// marked as among the top ones.
	prev, _ := d.Ckpt.GetPost(ctx, sc.PostId)
	afterLook := prev.Light
	var out []*tkstaskv1.Task
	for _, th := range refs {
		if th.ReplyCount <= int64(th.Inline) {
			_ = d.Ckpt.SetThread(ctx, th.CommentID, th.ReplyCount)
			continue
		}
		if prev, ok := d.Ckpt.GetThread(ctx, th.CommentID); ok && th.ReplyCount <= prev && sc.IncompleteMark == "" && !afterLook {
			c["threads_unchanged"]++
			continue
		}
		if recorded(t.Limits) {
			if s.keepThread(th, kept) {
				kept++
				c["threads_kept"]++
				if th.ReplyCount > int64(d.Cfg.TT.RepliesPageSize) {
					c["threads_left"]++
				}
			} else {
				c["threads_left"]++
			}
		}
		out = append(out, task.NewThread(t, commonv1.CrawlMode_CRAWL_MODE_FULL, &tkstaskv1.ThreadScope{
			PostId: sc.PostId, UserId: sc.UserId, PostCreatedAt: sc.CreatedAt, CommentId: th.CommentID,
			ReportedReplyCount: th.ReplyCount, Username: sc.Username, Photo: sc.Photo,
		}))
	}
	return out
}

// emitComments publishes one page of comments (and the replies quoted
// inline) with their images' metadata.
func emitComments(ctx context.Context, d *Deps, b *kafka.Batch, t *tkstaskv1.Task, src emit.Source, res parse.CommentsResult,
	st *checkpoint.State, c map[string]int64) error {
	for _, cb := range res.Comments {
		cm := cb.Comment
		if cm.CreatedAt != nil {
			st.NewestSeenUnix = max(st.NewestSeenUnix, cm.CreatedAt.AsTime().Unix())
		}
		cm.NeverFetched = d.neverFetched(t, cb.Media, true)
		if err := d.Emit.Comment(ctx, b, src, cm); err != nil {
			return err
		}
		st.ItemsSeen++
		if cm.Depth > 0 {
			c["replies"]++
		} else {
			c["comments"]++
		}
		n, err := d.media(ctx, b, t, src, cb.Media, true, fetcher{})
		if err != nil {
			return err
		}
		c["media_queued"] += n
	}
	if d.Cfg.Privacy.DownloadAuthorAvatars {
		n, err := d.authorAvatars(ctx, b, t, src, res.Comments)
		if err != nil {
			return err
		}
		c["avatars_queued"] += n
	}
	return nil
}

// authorAvatars queues the profile pictures of the page's comment and reply
// authors (owner D-097), as monitored accounts' are (D-061): media kind
// avatar owned by the author's account, its id from the picture's own key,
// so a picture is downloaded once and again only when it changes. The link
// is the comment's avatar_thumb, TikTok's smallest size (about 100 px).
// Pictures already stored, handed over or deleted are not queued again, and
// those of people who comment rarely are not downloaded at all (regulars);
// media files go from the downloader to TikTok's CDN directly, not through
// any proxy tier.
func (d *Deps) authorAvatars(ctx context.Context, b *kafka.Batch, t *tkstaskv1.Task, src emit.Source, cbs []parse.CommentBundle) (int64, error) {
	byID := map[string]*ttv1.Media{}
	stored := map[string]bool{} // metadata stored, no file
	var ids []string
	for _, cb := range cbs {
		a := cb.Comment.GetAuthor()
		if a == nil || a.GetUserId() == 0 || a.AvatarUrl == "" || cb.Comment.Redacted {
			continue
		}
		id := parse.AvatarMediaID(a.GetUserId(), a.AvatarUrl)
		if byID[id] != nil {
			continue
		}
		byID[id] = &ttv1.Media{Obs: cb.Comment.Obs, MediaId: id, Kind: ttv1.MediaKind_MEDIA_KIND_AVATAR, Variant: "original",
			UserId: a.GetUserId(), SourceUrl: a.AvatarUrl, SourceExpiresAt: parse.URLExpiry(a.AvatarUrl), AuthorKey: a.AuthorKey}
		ids = append(ids, id)
	}
	if len(ids) == 0 || !d.Cfg.TT.Media.KindOn(kindName(ttv1.MediaKind_MEDIA_KIND_AVATAR)) {
		return 0, nil
	}
	if d.DB != nil {
		rows, err := d.DB.Query(ctx, `SELECT media_id::text, coalesce(status IN ('stored', 'ready', 'deleted', 'expired', 'given_up'), false)
			FROM media WHERE media_id = ANY($1::uuid[])`, ids)
		if err != nil {
			return 0, err
		}
		var id string
		var file bool
		if _, err := pgx.ForEachRow(rows, []any{&id, &file}, func() error {
			if !file {
				stored[id] = true
				return nil
			}
			delete(byID, id)
			metrics.CommenterAvatars.WithLabelValues("known").Inc()
			return nil
		}); err != nil {
			return 0, err
		}
	}
	regular, err := d.regulars(ctx, cbs, byID)
	if err != nil {
		return 0, err
	}
	var queued int64
	for _, id := range ids {
		m := byID[id]
		if m == nil {
			continue
		}
		if regular != nil && !regular[m.GetUserId()] {
			metrics.CommenterAvatars.WithLabelValues("left_out").Inc()
			if stored[id] {
				continue // its metadata too is known already
			}
			if err := d.Emit.Media(ctx, b, src, m); err != nil {
				return queued, err
			}
			continue
		}
		if err := d.Emit.Media(ctx, b, src, m); err != nil {
			return queued, err
		}
		rec, err := d.Producer.Record(topics.TaskMedia, m.MediaId, task.NewMedia(t.JobId, m))
		if err != nil {
			return queued, err
		}
		b.Add(ctx, rec)
		queued++
		metrics.CommenterAvatars.WithLabelValues("queued").Inc()
	}
	return queued, nil
}

// regulars returns which authors of pics comment often enough for their
// picture to be downloaded (owner, 2026-12-30: most pictures were deleted
// unread): privacy.author_avatars_min_comments comments or replies, or
// comments on author_avatars_min_accounts monitored accounts, the page's
// included. nil: every author's is.
//
// It reads at most min_comments rows an author by comments_author_idx: with
// that many the author passes, with fewer they are all there are, so the
// accounts among them are counted right too.
func (d *Deps) regulars(ctx context.Context, cbs []parse.CommentBundle, pics map[string]*ttv1.Media) (map[int64]bool, error) {
	least, accounts := d.Cfg.Privacy.AuthorAvatarsMinComments, d.Cfg.Privacy.AuthorAvatarsMinAccounts
	if least <= 1 || accounts == 1 || d.DB == nil || len(pics) == 0 {
		return nil, nil
	}
	type author struct {
		id            int64
		comments, via map[int64]bool
	}
	byKey := map[string]*author{}
	wanted := map[int64]*author{}
	for _, m := range pics {
		if wanted[m.GetUserId()] != nil {
			continue // two pictures of one person on a page
		}
		key := m.AuthorKey
		if len(key) == 0 {
			key = d.Emit.Key(m.GetUserId())
		}
		a := &author{id: m.GetUserId(), comments: map[int64]bool{}, via: map[int64]bool{}}
		byKey[string(key)], wanted[a.id] = a, a
	}
	for _, cb := range cbs {
		if a := wanted[cb.Comment.GetAuthor().GetUserId()]; a != nil {
			a.comments[cb.Comment.CommentId], a.via[cb.Comment.UserId] = true, true
		}
	}
	out := map[int64]bool{}
	pass := func(a *author) bool {
		return len(a.comments) >= least || (accounts > 0 && len(a.via) >= accounts)
	}
	var ask [][]byte
	for k, a := range byKey {
		if out[a.id] = pass(a); !out[a.id] {
			ask = append(ask, []byte(k))
		}
	}
	if len(ask) == 0 {
		return out, nil
	}
	rows, err := d.DB.Query(ctx, `SELECT k.author_key, c.comment_id, c.user_id FROM unnest($1::bytea[]) AS k(author_key)
		CROSS JOIN LATERAL (SELECT comment_id, user_id FROM comments WHERE author_key = k.author_key LIMIT $2) c`, ask, least)
	if err != nil {
		return nil, err
	}
	var key []byte
	var comment, via int64
	if _, err := pgx.ForEachRow(rows, []any{&key, &comment, &via}, func() error {
		if a := byKey[string(key)]; a != nil {
			a.comments[comment], a.via[via] = true, true
		}
		return nil
	}); err != nil {
		return nil, err
	}
	for _, a := range byKey {
		out[a.id] = pass(a)
	}
	return out, nil
}

func topLevelSeen(res parse.CommentsResult) []jobs.SeenComment {
	out := make([]jobs.SeenComment, 0, len(res.Comments))
	for _, cb := range res.Comments {
		if cb.Comment.Depth == 0 {
			out = append(out, jobs.SeenComment{ID: cb.Comment.CommentId, Replies: cb.Comment.GetReplyCount()})
		}
	}
	return out
}

// ThreadStage reads the replies of one comment, 3 a page as the web app
// asks (each page one signature), to the end.
type ThreadStage struct{ D *Deps }

func (s *ThreadStage) Run(ctx context.Context, t *tkstaskv1.Task) Outcome {
	d := s.D
	// yield_after counts from here: with the wait for an identity, the
	// task stays well inside its lease (crawler.lease_ttl; fbs ad5ad88).
	started := time.Now()
	sc := t.GetThread()
	c := map[string]int64{}
	if sc == nil {
		return Outcome{Result: Fail, Reason: "thread task without thread scope"}
	}
	if sc.Username == "" {
		return Outcome{Result: Fail, Reason: "thread task without the account's username"}
	}
	id, err := d.identity(ctx, "replies", t.Stalls)
	if err != nil {
		return noIdentity(t, err, c)
	}
	defer d.Pool.Release(id)
	page := postURL(id, sc.Username, sc.PostId, sc.Photo)
	if out, stop := d.ensurePage(ctx, t, id, page, c); stop {
		return out
	}
	st, saved, err := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
	if err != nil {
		return retry(t, "", "30s", "checkpoint: "+err.Error(), c)
	}
	st.Resume(c)
	if st.Cursor == "" {
		st.Cursor = t.Cursor
	}
	if !saved {
		st.ItemsSeen = sc.ItemsSeen
	}
	q, _ := d.Client.Registry.Get(repliesQuery)
	src := emit.Source{JobID: t.JobId, Query: repliesQuery, Variant: q.DocID, ParserVersion: parse.Version, Mode: t.Mode, Region: regionOf(id)}
	cc := parse.CommentContext{PostID: sc.PostId, UserID: sc.UserId, PostCreatedAt: sc.PostCreatedAt, Replies: true, ParentCommentID: sc.CommentId}
	popt := parse.Options{AuthorKey: d.Emit.Key, Query: repliesQuery, Variant: q.DocID}

	finished, exhausted := false, false
	for !finished {
		if kafka.IsDraining(ctx) || st.Pages >= d.Cfg.Crawler.YieldPages || time.Since(started) > d.Cfg.Crawler.YieldAfter {
			break
		}
		if d.Jobs.Cancelled(ctx, t.JobId) {
			return done(map[string]int64{"cancelled": 1})
		}
		cursor := offset(st.Cursor)
		resp, err := d.Client.Do(ctx, id, graphql.Request{Query: repliesQuery,
			Vars:   map[string]any{"item_id": sc.PostId, "comment_id": sc.CommentId, "count": d.Cfg.TT.RepliesPageSize, "cursor": cursor},
			PageID: sc.UserId, PageBucket: replyBucket(t.Lane), PageRPS: d.Cfg.TT.AccountRPSReplies, Fast: t.Lane == tkstaskv1.Lane_LANE_P0, Lane: topics.LaneName(t.Lane), Referer: page})
		c["requests"]++
		if err != nil {
			return requestFailed(t, st.Cursor, err, c)
		}
		c["wire_bytes"] += resp.BytesIn + resp.BytesOut
		if resp.Class != detect.OK {
			return respOutcome(t, resp, st.Cursor, c)
		}
		res, rep := parse.Comments(resp.Body, cc, popt)
		d.Client.Parsed(resp, rep.OK())
		for _, f := range rep.Optional {
			metrics.ParseMissingField.WithLabelValues(repliesQuery, f).Inc()
		}
		if !rep.OK() {
			metrics.ParseTotal.WithLabelValues(repliesQuery, strconv.Itoa(parse.Version), "drift").Inc()
			return classOutcome(t, detect.SchemaDrift, fmt.Sprint(rep.Missing), st.Cursor, c)
		}
		metrics.ParseTotal.WithLabelValues(repliesQuery, strconv.Itoa(parse.Version), "ok").Inc()
		for k, n := range res.Dropped {
			c["dropped_"+k] += int64(n)
		}
		for _, cb := range res.Comments {
			cb.Comment.Top = sc.Top
		}
		b := d.Producer.NewBatch()
		if err := emitComments(ctx, d, b, t, src, res, &st, c); err != nil {
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		if err := b.Wait(ctx); err != nil {
			return retry(t, st.Cursor, "30s", "produce: "+err.Error(), c)
		}
		st.Pages++
		capped := light(t.Limits) || // one page
			(t.Limits.GetMaxCommentsPerPost() > 0 && st.ItemsSeen >= t.Limits.GetMaxCommentsPerPost())
		switch {
		case !res.HasMore:
			finished, exhausted = true, true
		case capped || res.Cursor <= cursor:
			finished = true
		default:
			st.Cursor = strconv.FormatInt(res.Cursor, 10)
		}
		if err := d.saveCkpt(ctx, t, st, c); err != nil {
			slog.Warn("thread: checkpoint save failed", "err", err)
		}
	}
	c["reply_pages"] += int64(st.Pages)
	if !finished {
		next := task.Continuation(t, st.Cursor)
		next.GetThread().ItemsSeen = st.ItemsSeen
		metrics.TaskYields.WithLabelValues("thread").Inc()
		return Outcome{Result: Continue, Next: next, Counters: c}
	}
	state := jobs.PostComplete
	if !exhausted {
		state = jobs.PostPartial
		c["threads_capped"]++
	}
	metrics.CommentReads.WithLabelValues("thread", state).Inc()
	// Read as far as it will be: the next read of the post re-reads it once
	// its reply count grows.
	// A light look's page does not count as the thread, nor do replies that
	// went out marked.
	if !sc.Top && (exhausted || !light(t.Limits)) {
		_ = d.Ckpt.SetThread(ctx, sc.CommentId, sc.ReportedReplyCount)
	}
	return done(c)
}

// commentBucket and replyBucket name the pace (tt.account_rps) of an
// account's comment and reply calls: each kind has its own, and so have the
// backfill lane's. A busy post hands on thousands of threads; on one shared
// pace those waiting crowded out the account's comment reads, which bring
// about twenty times as much a call (2026-12-26: comments nearly stood
// still for 35 minutes), and an account's checks waited behind the replies
// of its own year's walk.
func commentBucket(lane tkstaskv1.Lane) string {
	if lane == tkstaskv1.Lane_LANE_P2 {
		return ""
	}
	return "comments"
}

func replyBucket(lane tkstaskv1.Lane) string {
	if lane == tkstaskv1.Lane_LANE_P2 {
		return "replies:p2"
	}
	return "replies"
}

// offset reads a comment stream's saved cursor: TikTok's offset.
func offset(saved string) int64 {
	v, _ := strconv.ParseInt(saved, 10, 64)
	return max(v, 0)
}

// postURL is a post's page, the comment calls' referer: /@<username>/video/
// <id>, or /photo/ for a photo post.
func postURL(id *session.Identity, username string, postID int64, photo bool) string {
	kind := "/video/"
	if photo {
		kind = "/photo/"
	}
	u, _ := id.Base.Parse(task.ProfilePath(username) + kind + strconv.FormatInt(postID, 10))
	return u.String()
}
