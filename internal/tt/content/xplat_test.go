package content

import (
	"context"
	"testing"
	"time"

	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/xplat"
)

// Other platforms' accounts named on TikTok go out on discovery.candidate.v1
// for their collectors: active platforms only, conforming in production,
// again when a new TikTok account names one, not for a repeat.
func TestXPlat(t *testing.T) {
	ctx := context.Background()
	e, p := newEmitter(t)
	e.Options = prod
	record := func(uid int64, postID *int64, source string, at time.Time, texts ...string) {
		t.Helper()
		if err := pgx.BeginFunc(ctx, e.DB, func(tx pgx.Tx) error {
			return xplat.Record(ctx, tx, xplat.Find(texts...), source, uid, postID, at)
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.DB.Exec(ctx, `INSERT INTO accounts (user_id, sec_uid, username, author_key) VALUES (6900000000000000001, 'sec-1', 'demo.tt', '\x01')`); err != nil {
		t.Fatal(err)
	}
	record(6900000000000000001, nil, xplat.InProfile, t0, "IG: @demo_ig  fb.com/profile.php?id=100000000000001  x.com/demo_x")
	x := &XPlat{E: e}
	n, err := x.Tick(ctx)
	if err != nil || n != 2 {
		t.Fatalf("first tick: %d, %v (want ig and fb, not the reserved x)", n, err)
	}
	got := p.take()[TopicCandidate]
	if len(got) != 2 {
		t.Fatalf("records %d", len(got))
	}
	byTarget := map[string]*discoveryv1.Candidate{}
	for _, r := range got {
		var c discoveryv1.Candidate
		if err := proto.Unmarshal(r.Value, &c); err != nil {
			t.Fatal(err)
		}
		byTarget[c.TargetPlatform] = &c
	}
	ig, fb := byTarget["ig"], byTarget["fb"]
	if ig == nil || ig.Account.Handle != "demo_ig" || ig.Source != discoveryv1.Source_SOURCE_PROFILE_LINK || ig.FoundBy != "tks" ||
		ig.SourcePlatform != "tt" || ig.Outcome != discoveryv1.Outcome_OUTCOME_PENDING ||
		ig.Evidence[0].ContentId != "tt:account:6900000000000000001" || ig.Evidence[0].Url != "https://www.tiktok.com/@demo.tt" {
		t.Errorf("ig candidate %v", ig)
	}
	if fb == nil || fb.Account.Id != "fb:account:100000000000001" || fb.Account.NativeId != "100000000000001" {
		t.Errorf("fb candidate %v", fb)
	}
	if n, err := x.Tick(ctx); err != nil || n != 0 {
		t.Fatalf("nothing new: %d, %v", n, err)
	}
	// The same account again: a sighting, nothing to send.
	record(6900000000000000001, nil, xplat.InProfile, t0.Add(time.Hour), "IG: @demo_ig")
	if n, err := x.Tick(ctx); err != nil || n != 0 {
		t.Fatalf("repeat: %d, %v", n, err)
	}
	// Another TikTok account names it in a caption: sent again, two accounts.
	post := int64(7400000000000000009)
	record(6900000000000000002, &post, xplat.InContent, t0.Add(2*time.Hour), "follow instagram.com/demo_ig")
	if n, err := x.Tick(ctx); err != nil || n != 1 {
		t.Fatalf("new account: %d, %v", n, err)
	}
	r := p.take()[TopicCandidate]
	var c discoveryv1.Candidate
	if len(r) != 1 || proto.Unmarshal(r[0].Value, &c) != nil || c.Evidence[0].DistinctSources != 2 ||
		c.Source != discoveryv1.Source_SOURCE_LINK_IN_CONTENT || c.Evidence[0].ContentId != "tt:post:7400000000000000009" {
		t.Errorf("republished %v", &c)
	}
}
