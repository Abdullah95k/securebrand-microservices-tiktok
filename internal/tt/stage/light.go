package stage

import (
	"cmp"
	"context"
	"slices"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/session"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/parse"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
)

// light reports whether the job follows its account lightly (tt.light;
// owner D-232). The scheduler decides it; an on-demand job never does.
func light(l *tkstaskv1.Limits) bool {
	return l.GetFollowing() == tkstaskv1.Following_FOLLOWING_LIGHT
}

// recorded reports whether what light following would leave out of the
// job is counted, while everything is read (tt.light.mode: record).
func recorded(l *tkstaskv1.Limits) bool {
	return l.GetFollowing() == tkstaskv1.Following_FOLLOWING_LIGHT_RECORD
}

// lookPages bounds a look's requests: TikTok serves tt.light.max_comments
// in one page, and a few more only when it answers short ones.
const lookPages = 4

// look reads a lightly followed post's top comments and its largest
// threads (tt.light). Nothing is published before the last page is in:
// whether anything of the post is left out decides what every comment is
// marked with (tt.v1.Comment.top). A retry begins anew, one request in
// most cases. A look proves no deletion.
func (s *PostStage) look(ctx context.Context, t *tkstaskv1.Task, id *session.Identity, page string, src emit.Source,
	cc parse.CommentContext, popt parse.Options, c map[string]int64) Outcome {
	d, l, sc := s.D, s.D.Cfg.TT.Light, t.GetPost()
	if d.Jobs.Cancelled(ctx, t.JobId) {
		_ = d.Ckpt.ReleasePostRead(ctx, sc.PostId, t.JobId)
		return done(map[string]int64{"cancelled": 1})
	}
	size := int(min(int64(d.Cfg.TT.CommentsPageSize), l.MaxComments))
	var pages []parse.CommentsResult
	var refs []parse.ThreadRef
	var cursor, read int64
	more := true
	for more && read < l.MaxComments && len(pages) < lookPages {
		res, out, stop := s.page(ctx, t, id, page, cursor, size, "", cc, popt, c)
		if stop {
			return out
		}
		for _, cb := range res.Comments {
			if cb.Comment.Depth == 0 {
				read++
			}
		}
		pages, refs, more = append(pages, res), append(refs, res.Threads...), res.HasMore
		if res.Cursor <= cursor {
			break // more said or not, the offset does not move
		}
		cursor = res.Cursor
	}

	prev, _ := d.Ckpt.GetPost(ctx, sc.PostId)
	left := more
	kept := 0
	var threads []*tkstaskv1.Task
	var covered []parse.ThreadRef
	for _, th := range largest(refs) {
		if th.ReplyCount <= int64(th.Inline) {
			covered = append(covered, th)
			continue
		}
		// Read whole before, and not by a look: nothing of it is left out.
		if n, ok := d.Ckpt.GetThread(ctx, th.CommentID); ok && th.ReplyCount <= n && !prev.Light && sc.IncompleteMark == "" {
			c["threads_unchanged"]++
			continue
		}
		if !t.Limits.GetIncludeReplies() || !s.keepThread(th, kept) {
			c["threads_left"]++
			left = true
			continue
		}
		kept++
		left = left || th.ReplyCount > int64(d.Cfg.TT.RepliesPageSize)
		threads = append(threads, task.NewThread(t, commonv1.CrawlMode_CRAWL_MODE_FULL, &tkstaskv1.ThreadScope{
			PostId: sc.PostId, UserId: sc.UserId, PostCreatedAt: sc.CreatedAt, CommentId: th.CommentID,
			ReportedReplyCount: th.ReplyCount, Username: sc.Username, Photo: sc.Photo}))
	}
	for _, th := range threads {
		th.GetThread().Top = left
	}

	var st checkpoint.State
	b := d.Producer.NewBatch()
	for _, res := range pages {
		for _, cb := range res.Comments {
			cb.Comment.Top = left
		}
		if err := emitComments(ctx, d, b, t, src, res, &st, c); err != nil {
			return retry(t, "", "30s", err.Error(), c)
		}
	}
	if err := b.Wait(ctx); err != nil {
		return retry(t, "", "30s", "produce: "+err.Error(), c)
	}
	if err := d.spawn(ctx, threads...); err != nil {
		return retry(t, "", "30s", err.Error(), c)
	}
	c["threads_spawned"] += int64(len(threads))
	c["comment_pages"] += int64(len(pages))

	state := jobs.PostComplete
	if left {
		state = jobs.PostPartial
		c["comments_capped"]++
		metrics.LightLeftOut.WithLabelValues("comment").Add(float64(max(sc.CommentCountSeen-st.ItemsSeen, 0)))
	} else {
		for _, th := range covered {
			_ = d.Ckpt.SetThread(ctx, th.CommentID, th.ReplyCount)
		}
		if sc.IncompleteMark != "" {
			_ = d.Ckpt.ClearIncomplete(ctx, sc.PostId, sc.IncompleteMark)
		}
	}
	_ = d.Jobs.UpdatePostState(ctx, t.JobId, sc.PostId, state)
	metrics.CommentReads.WithLabelValues("post", state).Inc()
	_ = d.Ckpt.SetPost(ctx, sc.PostId, checkpoint.PostCache{Reported: sc.CommentCountSeen, ThreadsComplete: true,
		NewestComment: max(prev.NewestComment, st.NewestSeenUnix), ReadAt: d.now().Unix(), Light: left})
	_ = d.Ckpt.ReleasePostRead(ctx, sc.PostId, t.JobId)
	return done(c)
}

// largest returns refs with the most replies first.
func largest(refs []parse.ThreadRef) []parse.ThreadRef {
	out := slices.Clone(refs)
	slices.SortStableFunc(out, func(a, b parse.ThreadRef) int { return cmp.Compare(b.ReplyCount, a.ReplyCount) })
	return out
}

// keepThread reports whether a look that took kept threads takes th too.
func (s *PostStage) keepThread(th parse.ThreadRef, kept int) bool {
	l := s.D.Cfg.TT.Light
	return th.ReplyCount >= l.MinReplies && kept < l.MaxThreads
}

// recordLeftOut counts, in record mode, what a look would have left out of
// a whole read of items comments and replies quoted beside them.
func (d *Deps) recordLeftOut(t *tkstaskv1.Task, c map[string]int64, items int64) {
	if recorded(t.Limits) {
		metrics.LightLeftOut.WithLabelValues("comment").Add(float64(max(items-d.Cfg.TT.Light.MaxComments, 0)))
		metrics.LightLeftOut.WithLabelValues("thread").Add(float64(c["threads_left"]))
	}
}
