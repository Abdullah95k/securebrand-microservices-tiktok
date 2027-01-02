package stage

import (
	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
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

// lightLeftOut counts what a look at a post's comments left out, or in
// record mode would have: comments past the top ones (light: those TikTok
// counts and the look did not read, replies among them) and threads.
func (d *Deps) lightLeftOut(t *tkstaskv1.Task, c map[string]int64, items int64, exhausted bool) {
	switch {
	case light(t.Limits):
		if !exhausted {
			left := t.GetPost().GetCommentCountSeen() - items
			metrics.LightLeftOut.WithLabelValues("comment").Add(float64(max(left, 0)))
		}
	case recorded(t.Limits):
		metrics.LightLeftOut.WithLabelValues("comment").Add(float64(max(items-d.Cfg.TT.Light.MaxComments, 0)))
		metrics.LightLeftOut.WithLabelValues("thread").Add(float64(c["threads_left"]))
	}
}
