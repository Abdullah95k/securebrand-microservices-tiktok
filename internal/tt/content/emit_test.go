package content

import (
	"context"
	"errors"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	mediav1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/media/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

type fakeProducer struct {
	recs  []*kgo.Record
	fail  bool
	calls int
}

func (f *fakeProducer) Topic(base string) string { return base }

func (f *fakeProducer) ProduceSync(_ context.Context, recs ...*kgo.Record) error {
	if f.fail {
		return errors.New("broker down")
	}
	f.calls++
	f.recs = append(f.recs, recs...)
	return nil
}

// take returns the records produced since the last call, by topic.
func (f *fakeProducer) take() map[string][]*kgo.Record {
	out := map[string][]*kgo.Record{}
	for _, r := range f.recs {
		out[r.Topic] = append(out[r.Topic], r)
	}
	f.recs = nil
	return out
}

func newEmitter(t *testing.T) (*Emitter, *fakeProducer) {
	t.Helper()
	ctx := context.Background()
	db, err := ttstore.Open(ctx, testenv.EmptyPostgres(t), 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := ttstore.MigrateUp(ctx, db); err != nil {
		t.Fatal(err)
	}
	p := &fakeProducer{}
	return &Emitter{DB: db, Producer: p}, p
}

func withMetrics(p *ttv1.Post) []proto.Message {
	return []proto.Message{p, &ttv1.PostMetrics{Obs: p.Obs, PostId: p.PostId, UserId: p.UserId, Counts: p.Counts}}
}

func counts(got map[string][]*kgo.Record) map[string]int {
	out := map[string]int{}
	for k, v := range got {
		out[k] = len(v)
	}
	return out
}

func TestGate(t *testing.T) {
	ctx := context.Background()
	e, p := newEmitter(t)
	step := func(name string, msgs []proto.Message, want map[string]int) map[string][]*kgo.Record {
		t.Helper()
		if err := e.Emit(ctx, msgs); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := p.take()
		for _, tp := range []string{topicPost, topicMetrics} {
			if len(got[tp]) != want[tp] {
				t.Fatalf("%s: %s sent %d, want %d (all: %v)", name, tp, len(got[tp]), want[tp], counts(got))
			}
		}
		return got
	}
	first := step("first read", withMetrics(post(t0, "caption", 100)), map[string]int{topicPost: 1, topicMetrics: 1})
	for _, r := range first[topicPost] {
		if string(r.Key) != "tt:post:7400000000000000001" || headerOf(r, HeaderContract) == "" || headerOf(r, HeaderType) != "securebrand.content.v1.Post" {
			t.Fatalf("record key %q headers %v", r.Key, r.Headers)
		}
	}
	step("redelivered", withMetrics(post(t0, "caption", 100)), nil)
	step("counts changed", withMetrics(post(t0.Add(time.Hour), "caption", 200)), map[string]int{topicMetrics: 1})
	step("nothing changed", withMetrics(post(t0.Add(2*time.Hour), "caption", 200)), nil)
	step("a day later", withMetrics(post(t0.Add(26*time.Hour), "caption", 200)), map[string]int{topicMetrics: 1})
	step("older read", withMetrics(post(t0.Add(-time.Hour), "other caption", 300)), nil)
	got := step("caption edited", withMetrics(post(t0.Add(27*time.Hour), "new caption", 200)), map[string]int{topicPost: 1})
	var m contentv1.Post
	if err := proto.Unmarshal(got[topicPost][0].Value, &m); err != nil {
		t.Fatal(err)
	}
	if !m.Flags.GetEdited() || !m.Flags.GetEditedAt().GetAt().AsTime().Equal(t0.Add(27*time.Hour)) {
		t.Fatalf("flags %v", m.Flags)
	}

	// A produce that fails rolls the gate back: the retry sends the same
	// event, with the same id.
	p.fail = true
	if err := e.Emit(ctx, withMetrics(post(t0.Add(28*time.Hour), "third caption", 200))); err == nil {
		t.Fatal("a failed produce passed")
	}
	p.fail = false
	got = step("retried", withMetrics(post(t0.Add(28*time.Hour), "third caption", 200)), map[string]int{topicPost: 1})
	again := []proto.Message{post(t0.Add(28*time.Hour), "third caption", 200)}
	evs := latest(Map(again, nil, nil))
	evs[0].Seal()
	if err := proto.Unmarshal(got[topicPost][0].Value, &m); err != nil {
		t.Fatal(err)
	}
	if m.Envelope.EventId != evs[0].Msg.(*contentv1.Post).Envelope.EventId {
		t.Fatal("the retry's event id differs from the first attempt's")
	}
}

// A comment deleted and seen again is sent each time; a reply's counts go
// on content.metrics.v1 keyed by the post.
func TestCommentLifecycle(t *testing.T) {
	ctx := context.Background()
	e, p := newEmitter(t)
	c := comment(t0, 0, nil, nil)
	if err := e.Emit(ctx, []proto.Message{c}); err != nil {
		t.Fatal(err)
	}
	got := p.take()
	if len(got[topicComment]) != 1 || len(got[topicMetrics]) != 1 || string(got[topicMetrics][0].Key) != "tt:post:7400000000000000001" {
		t.Fatalf("first read: %v", counts(got))
	}
	del := &ttv1.Comment{Obs: obs(t0.Add(time.Hour)), CommentId: c.CommentId, PostId: c.PostId, Status: ttv1.CommentStatus_COMMENT_STATUS_DELETED}
	if err := e.Emit(ctx, []proto.Message{del}); err != nil {
		t.Fatal(err)
	}
	got = p.take()
	var m contentv1.Comment
	if len(got[topicComment]) != 1 || proto.Unmarshal(got[topicComment][0].Value, &m) != nil ||
		!m.Envelope.Partial || m.Status.Availability != contentv1.Availability_AVAILABILITY_DELETED {
		t.Fatalf("deletion: %v %v", counts(got), m.Status)
	}
	back := comment(t0.Add(2*time.Hour), 0, nil, nil)
	if err := e.Emit(ctx, []proto.Message{back}); err != nil {
		t.Fatal(err)
	}
	got = p.take()
	if len(got[topicComment]) != 1 || proto.Unmarshal(got[topicComment][0].Value, &m) != nil ||
		m.Status.Availability != contentv1.Availability_AVAILABILITY_VISIBLE || m.Flags.GetEdited() {
		t.Fatalf("seen again: %v %v %v", counts(got), m.Status, m.Flags)
	}
}

func headerOf(r *kgo.Record, k string) string {
	for _, h := range r.Headers {
		if h.Key == k {
			return string(h.Value)
		}
	}
	return ""
}

// What discovery reads of accounts nobody follows never reaches the change
// gate; the same posts pass once the account is on the schedule. Other jobs'
// records pass, also those of an account whose schedule has no user id yet.
func TestFoundAccountsStayInside(t *testing.T) {
	ctx := context.Background()
	e, p := newEmitter(t)
	jobs := map[string]string{}
	for _, kind := range []string{"entry", "discover", "backfill", "on_demand"} {
		var id string
		if err := e.DB.QueryRow(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, account_ref, params, status)
			VALUES (gen_random_uuid(), $1, 3, 'full', 'u:x', '{}', 'running') RETURNING job_id::text`, kind).Scan(&id); err != nil {
			t.Fatal(err)
		}
		jobs[kind] = id
	}
	if _, err := e.DB.Exec(ctx, `INSERT INTO account_schedule (account_ref, user_id, enabled, interval_seconds, next_run_at)
		VALUES ('u:followed', 2, true, 9900, now()), ('u:stopped', 3, false, 9900, now())`); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	read := func(kind string, user, id int64) []proto.Message {
		at = at.Add(time.Second)
		o := &commonv1.Observation{ObservedAt: timestamppb.New(at), JobIds: []string{jobs[kind]}}
		sound := id * 10
		ps := &ttv1.Post{Obs: o, PostId: id, UserId: user, CreatedAt: timestamppb.New(at), Caption: "a", MusicId: &sound,
			Kind: ttv1.PostKind_POST_KIND_VIDEO, Counts: &ttv1.PostCounts{}}
		return append(withMetrics(ps), &ttv1.Music{Obs: o, MusicId: sound, Title: "s"},
			&ttv1.Account{Obs: o, UserId: user, SecUid: "s", Username: "u", Status: ttv1.AccountStatus_ACCOUNT_STATUS_ACTIVE,
				Source: ttv1.AccountSource_ACCOUNT_SOURCE_PROFILE_PAGE})
	}
	for _, c := range []struct {
		name string
		msgs []proto.Message
		out  bool
	}{
		{"entry check, nobody's", read("entry", 1, 11), false},
		{"hashtag page, nobody's", read("discover", 1, 12), false},
		{"hashtag page, no longer followed", read("discover", 3, 13), false},
		{"hashtag page, followed", read("discover", 2, 14), true},
		{"first read, user id not known yet", read("backfill", 1, 11), true},
		{"on demand, nobody's", read("on_demand", 4, 12), true},
	} {
		if err := e.Emit(ctx, c.msgs); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		got := counts(p.take())
		if sent := got["content.post.v1"] == 1 && got["content.audio.v1"] == 1 && got["content.account.v1"] >= 1; sent != c.out || (!c.out && len(got) > 0) {
			t.Errorf("%s: sent %v", c.name, got)
		}
	}
	e.Found = true
	if err := e.Emit(ctx, read("entry", 1, 15)); err != nil {
		t.Fatal(err)
	}
	if got := counts(p.take()); got["content.post.v1"] != 1 {
		t.Errorf("tt.content.found: %v", got)
	}
}

// The files of a post or comment that tks never downloads are announced as
// never stored when the post goes out, and only then: not with an unchanged
// one, and not those stored while it was young.
func TestNeverStoredGoesWithItsPost(t *testing.T) {
	ctx := context.Background()
	e, p := newEmitter(t)
	const cover, video, image = "11111111-1111-5111-8111-111111111111", "22222222-2222-5222-8222-222222222222", "33333333-3333-5333-8333-333333333333"
	if _, err := e.DB.Exec(ctx, `INSERT INTO media (media_id, source_media_id, kind, variant, status) VALUES ($1::uuid, 'x', 'cover', 'original', 'deleted'),
		($2::uuid, 'x', 'video', 'sd', 'discovered')`, cover, video); err != nil {
		t.Fatal(err)
	}
	old := post(t0, "old", 5)
	old.VideoMediaId, old.NeverFetched = video, []string{cover, video}
	c := comment(t0, 0, nil, nil)
	c.ImageMediaIds, c.NeverFetched = []string{image}, []string{image}
	if err := e.Emit(ctx, []proto.Message{old, c}); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, r := range p.take()[TopicMediaDeleted] {
		var m mediav1.MediaDeleted
		if err := proto.Unmarshal(r.Value, &m); err != nil {
			t.Fatal(err)
		}
		if m.Reason != mediav1.DeleteReason_DELETE_REASON_NEVER_STORED || string(r.Key) != m.MediaId {
			t.Errorf("event %v, key %s", &m, r.Key)
		}
		got[m.MediaId] = true
	}
	if len(got) != 2 || !got["tt:media:"+video] || !got["tt:media:"+image] {
		t.Errorf("announced %v, want the video and the comment's image, not the cover stored before", got)
	}
	again := proto.Clone(old).(*ttv1.Post)
	again.Obs = obs(t0.Add(time.Hour))
	if err := e.Emit(ctx, []proto.Message{again}); err != nil {
		t.Fatal(err)
	}
	if n := len(p.take()[TopicMediaDeleted]); n != 0 {
		t.Errorf("%d announced with an unchanged post, want none", n)
	}
}
