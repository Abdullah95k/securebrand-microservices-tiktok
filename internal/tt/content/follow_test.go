package content

import (
	"context"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
)

func follow(at time.Time, dir ttv1.FollowDirection, person int64, followers int64) *ttv1.Follow {
	return &ttv1.Follow{Obs: &commonv1.Observation{ObservedAt: timestamppb.New(at)}, UserId: 7001, Direction: dir,
		Person:  &ttv1.Person{AuthorKey: []byte{1}, UserId: proto.Int64(person), Username: "fan", Nickname: "Fan"},
		Private: proto.Bool(false), VideoCount: proto.Int64(3), FollowerCount: proto.Int64(followers)}
}

// A follow link goes on content.follow.v1 keyed by the monitored account,
// one gate row per link: sent when new or changed, and at most once a day
// when only seen again; nothing goes while tt.content.follows is off.
func TestFollowLinks(t *testing.T) {
	ctx := context.Background()
	e, p := newEmitter(t)
	e.Options = conformance.Options{Production: true}
	at := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	fol, fing := ttv1.FollowDirection_FOLLOW_DIRECTION_FOLLOWER, ttv1.FollowDirection_FOLLOW_DIRECTION_FOLLOWING
	sent := func(name string, msgs []proto.Message, want int) []*contentv1.Follow {
		t.Helper()
		if err := e.Emit(ctx, msgs); err != nil {
			t.Fatal(err)
		}
		got := p.take()[topicFollow]
		if len(got) != want {
			t.Fatalf("%s: sent %d, want %d", name, len(got), want)
		}
		var out []*contentv1.Follow
		for _, r := range got {
			if string(r.Key) != "tt:account:7001" {
				t.Fatalf("%s: key %q", name, r.Key)
			}
			var m contentv1.Follow
			if err := proto.Unmarshal(r.Value, &m); err != nil {
				t.Fatal(err)
			}
			out = append(out, &m)
		}
		return out
	}
	sent("off", []proto.Message{follow(at, fol, 8001, 10)}, 0)
	e.Follows = true
	got := sent("new links", []proto.Message{follow(at, fol, 8001, 10), follow(at, fing, 8001, 10), follow(at, fol, 8002, 5)}, 3)
	m := got[0]
	if m.Envelope.Kind != "follow" || m.Envelope.Id != "tt:account:7001" || m.Person.GetId() == "" ||
		m.Person.GetHandle() != "fan" || m.GetPersonFollowers() == 0 || m.Direction == contentv1.FollowDirection_FOLLOW_DIRECTION_UNSPECIFIED {
		t.Errorf("record %v", m)
	}
	sent("seen again", []proto.Message{follow(at.Add(time.Hour), fol, 8001, 10)}, 0)
	sent("changed", []proto.Message{follow(at.Add(2*time.Hour), fol, 8001, 11)}, 1)
	sent("a day later", []proto.Message{follow(at.Add(27*time.Hour), fol, 8001, 11)}, 1)
	sent("the account itself", []proto.Message{follow(at, fol, 7001, 1)}, 0)
}
