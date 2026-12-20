package persist

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/xplat"
)

// Other platforms' accounts in a stored account's bio and in new posts'
// captions are recorded for the hand-off, only with the source on, and a
// caption read again is not counted twice.
func TestXPlatRecorded(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	for _, on := range []bool{false, true} {
		w := newWriter(t)
		w.Sightings = func(h string) bool { return on && h == xplat.Source }
		a := account(at, ttv1.AccountSource_ACCOUNT_SOURCE_PROFILE_PAGE, "demo.tt", 100, true)
		a.Bio, a.BioLink = "snap: demosnap", proto.String("https://instagram.com/demo_ig")
		if err := w.Accounts(ctx, []*ttv1.Account{a}); err != nil {
			t.Fatal(err)
		}
		p := post(1, at, 5, nil)
		p.Caption = "new drop on youtube.com/@demo-chan and fb.com/profile.php?id=100000000000001"
		for i := 0; i < 2; i++ {
			if err := w.Posts(ctx, []*ttv1.Post{p}); err != nil {
				t.Fatal(err)
			}
		}
		n := one[int](t, w.DB, `SELECT count(*) FROM xplat_found`)
		if !on {
			if n != 0 {
				t.Fatalf("source off: %d recorded", n)
			}
			continue
		}
		if n != 4 {
			t.Fatalf("recorded %d, want ig and sc from the bio, yt and fb from the caption", n)
		}
		if s := one[string](t, w.DB, `SELECT source FROM xplat_found WHERE target_platform = 'ig'`); s != xplat.InProfile {
			t.Errorf("ig source %s", s)
		}
		if s := one[int64](t, w.DB, `SELECT sightings FROM xplat_found WHERE target_platform = 'yt'`); s != 1 {
			t.Errorf("a caption read twice counted %d times", s)
		}
		if id := one[int64](t, w.DB, `SELECT post_id FROM xplat_found WHERE target_platform = 'fb'`); id != 1 {
			t.Errorf("fb post %d", id)
		}
	}
}
