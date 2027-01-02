package stage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/fakett"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/breaker"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/shared"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/tttest"
)

// outcomes records what the fleet's brake (AIMD) and the budget are told.
type outcomes struct {
	mu  sync.Mutex
	got map[detect.Class]int
}

func (o *outcomes) Observe(c detect.Class, _ string, _ int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.got[c]++
}

func sharedHarness(t *testing.T, f fakett.Faults) (*harness, *outcomes) {
	t.Helper()
	h := newHarness(t, tttest.Options{Faults: f, Proxy: config.Proxy{
		Tiers: []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"http://192.0.2.1:1"}},
			{Name: config.SharedTier, Kind: "static_list", Endpoints: []string{"http://gw.example:1", "http://gw.example:2", "http://gw.example:3"}}},
		Routing: map[string][]string{"default": {"isp"}}}})
	s := &h.d.Cfg.TT.Proxy.Shared
	s.Addresses, s.Work = 3, []string{config.SharedEntry, config.SharedHashtag}
	h.d.Shared = &shared.Guard{R: testenv.Redis(t), NS: testenv.TopicPrefix(), Cfg: *s}
	h.env.Proxies.Apart = h.d.Shared.Observe
	out := &outcomes{got: map[detect.Class]int{}}
	h.d.Client.Outcomes = out
	h.d.Client.Breakers = breaker.New(h.d.Cfg.TT.QueryBreaker)
	return h, out
}

func (h *harness) entry(acc *fakett.Account) jobs.Status {
	h.t.Helper()
	job := uuid.NewString()
	sc := &tkstaskv1.AccountScope{UserId: acc.UID, SecUid: acc.SecUID, Username: acc.Username, PageSeenAt: timestamppb.Now()}
	if err := h.d.spawn(context.Background(), task.NewEntry(job, sc)); err != nil {
		h.t.Fatal(err)
	}
	return h.drain(job)
}

// A found account's check through the shared addresses (platform D-233)
// reads as ever; what TikTok answers there does not reach the fleet's
// brakes.
func TestEntryOnSharedAddress(t *testing.T) {
	h, out := sharedHarness(t, fakett.Faults{})
	st := h.entry(h.env.World.Accounts()[0])
	if st.Counters["entry_read"] != 1 || st.Counters["posts"] == 0 || st.Counters[sharedWalled]+st.Counters[sharedWaits] != 0 {
		t.Fatalf("counters %v, want the account read", st.Counters)
	}
	if len(out.got) != 1 || out.got[detect.Transport] == 0 {
		t.Errorf("AIMD was told %v, want only traffic without a verdict", out.got)
	}
}

// A wall on a shared address ends the check: the same account is not asked
// for again over the next address. The query's breaker for the other exits
// stays shut, whatever happens there.
func TestSharedWallIsNotGotRound(t *testing.T) {
	h, out := sharedHarness(t, fakett.Faults{RateLimitEvery: 1}) // every call
	acc := h.env.World.Accounts()[0]
	st := h.entry(acc)
	if n := len(h.env.Requests("/api/creator/item_list/")); n != 1 || st.Counters[sharedWalled] != 1 || st.Counters["tasks_failed"] != 0 {
		t.Fatalf("%d list calls, counters %v; want one call and the check ended as walled", n, st.Counters)
	}
	if out.got[detect.RateLimited] != 0 {
		t.Errorf("AIMD was told %v, want no block", out.got)
	}
	for range 9 {
		h.entry(acc)
	}
	// Ten walls of ten: the group rests, and its work waits without a
	// request and without another exit.
	before := len(h.env.Requests(""))
	h.d.Shared.Now = func() time.Time { return time.Now().Add(time.Minute) } // past the state read
	if st := h.entry(acc); st.Counters[sharedWaits] != 1 || len(h.env.Requests("")) != before {
		t.Errorf("while it rests: counters %v, %d new requests; want it to wait", st.Counters, len(h.env.Requests(""))-before)
	}
	// Its hashtag pages wait too, and the target is not written off.
	st = discover(t, h, uuid.NewString(), &tkstaskv1.DiscoverScope{Source: DiscoverHashtag, Key: "x", Name: "x", MaxPages: 1, BootUsername: acc.Username})
	if st.Counters[sharedWaits] != 1 || readTarget(t, h, DiscoverHashtag, "x").stop != "" || len(h.env.Requests("")) != before {
		t.Errorf("hashtag while it rests: %v", st.Counters)
	}
}
