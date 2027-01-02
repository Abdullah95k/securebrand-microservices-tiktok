package shared

import (
	"context"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
)

// The group's brake (platform D-233): it rests for six hours once more than
// a tenth of at least 50 answers in an hour are walls, or half of ten; the
// third rest in a week switches it off until somebody switches it on.
func TestGuard(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	rdb := testenv.Redis(t)
	guard := func(ns string) *Guard {
		return &Guard{R: rdb, NS: testenv.TopicPrefix() + ns, Now: func() time.Time { return now },
			Cfg: config.SharedExits{MaxWalled: 0.1, MinAnswers: 50, Rest: 6 * time.Hour, OffAfter: 3}}
	}
	g, other := guard(""), (*Guard)(nil)
	other = &Guard{R: g.R, NS: g.NS, Cfg: g.Cfg, Now: g.Now} // another crawler's
	state := func(want string) {
		t.Helper()
		if got, err := g.State(ctx); err != nil || got != want {
			t.Errorf("state %q (%v), want %q", got, err, want)
		}
	}
	see := func(g *Guard, n int, c detect.Class, page bool) {
		for range n {
			g.Observe(c, page)
		}
	}
	// 45 good and 5 walls are a tenth: not more.
	see(g, 45, detect.OK, true)
	see(other, 5, detect.Checkpoint, true)
	state(Open)
	// Walls of calls are counted apart, and transport errors not at all.
	see(g, 3, detect.RegistryStale, false)
	see(g, 50, detect.Transport, true)
	state(Open)
	if !other.IsOpen(ctx) {
		t.Error("not open to another crawler")
	}
	see(g, 1, detect.LoginWall, true)
	state(Resting)
	if g.IsOpen(ctx) {
		t.Error("open while it rests")
	}
	now = now.Add(time.Minute)
	if other.IsOpen(ctx) {
		t.Error("another crawler does not see the rest")
	}
	now = now.Add(6 * time.Hour)
	state(Open)
	// A bad group does not wait for fifty.
	see(g, 5, detect.OK, false)
	see(g, 4, detect.Checkpoint, false)
	state(Open)
	see(g, 1, detect.Checkpoint, false)
	state(Resting)
	now = now.Add(7 * time.Hour)
	state(Open)
	// What was counted before the hour is forgotten.
	see(g, 9, detect.Checkpoint, true)
	now = now.Add(2 * time.Hour)
	see(g, 9, detect.Checkpoint, true)
	state(Open)
	see(g, 1, detect.Checkpoint, true)
	state(Off)
	now = now.Add(30 * 24 * time.Hour)
	state(Off)
	if err := g.On(ctx); err != nil {
		t.Fatal(err)
	}
	state(Open)
}
