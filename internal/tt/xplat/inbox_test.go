package xplat

import (
	"context"
	"encoding/json"
	"testing"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/discovery"
)

type fakeObserver struct{ got []discovery.Finding }

func (f *fakeObserver) Observe(_ context.Context, fd discovery.Finding) (discovery.Observed, error) {
	f.got = append(f.got, fd)
	return discovery.Observed{}, nil
}

func record(t *testing.T, c *discoveryv1.Candidate) *kgo.Record {
	t.Helper()
	b, err := proto.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Value: b}
}

// Candidates other collectors found for TikTok become handoff findings;
// tks's own, other platforms' and decided ones are skipped.
func TestInbox(t *testing.T) {
	obs := &fakeObserver{}
	in := &Inbox{D: obs}
	ctx := context.Background()
	for _, c := range []*discoveryv1.Candidate{
		{TargetPlatform: "tt", FoundBy: "igs", SourcePlatform: "ig", Source: discoveryv1.Source_SOURCE_PROFILE_LINK,
			Account:  &contentv1.AccountRef{Platform: "tt", Url: "https://www.tiktok.com/@demo.found?lang=ar"},
			Evidence: []*discoveryv1.Evidence{{Url: "https://www.instagram.com/demo_ig/"}}},
		{TargetPlatform: "tt", FoundBy: "fbs", Account: &contentv1.AccountRef{Platform: "tt", NativeId: "6900000000000000007",
			AltIds: map[string]string{"sec_uid": "MS4wdemo"}}},
		{TargetPlatform: "tt", FoundBy: "tks", Account: &contentv1.AccountRef{Handle: "own"}},
		{TargetPlatform: "ig", FoundBy: "yts", Account: &contentv1.AccountRef{Handle: "other"}},
		{TargetPlatform: "tt", FoundBy: "yts", Outcome: discoveryv1.Outcome_OUTCOME_ADDED, Account: &contentv1.AccountRef{Handle: "decided"}},
		{TargetPlatform: "tt", FoundBy: "yts", Account: &contentv1.AccountRef{Url: "https://example.org/x"}},
	} {
		if err := in.Handle(ctx, record(t, c)); err != nil {
			t.Fatal(err)
		}
	}
	if err := in.Handle(ctx, &kgo.Record{Value: []byte("not a proto \xff")}); err != nil {
		t.Fatal(err)
	}
	if len(obs.got) != 2 {
		t.Fatalf("findings %+v", obs.got)
	}
	a, b := obs.got[0], obs.got[1]
	var ev map[string]string
	_ = json.Unmarshal(a.Evidence, &ev)
	if a.How != Handoff || a.Via != "igs:ig" || a.Username != "demo.found" || ev["url"] != "https://www.instagram.com/demo_ig/" ||
		ev["source"] != "SOURCE_PROFILE_LINK" {
		t.Errorf("from a link: %+v %v", a, ev)
	}
	if b.Via != "fbs" || b.UserID != 6900000000000000007 || b.SecUID != "MS4wdemo" {
		t.Errorf("from ids: %+v", b)
	}
}
