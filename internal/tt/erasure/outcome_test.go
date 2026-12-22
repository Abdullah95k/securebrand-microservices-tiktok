package erasure_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/crawl/rawsink"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/s3x"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/erasure"
)

// flaky fails to send answers while down.
type flaky struct {
	*fakeProducer
	down bool
}

func (f *flaky) ProduceSync(ctx context.Context, recs ...*kgo.Record) error {
	if f.down && recs[0].Topic == content.TopicErasureOutcome {
		return errors.New("no broker")
	}
	return f.fakeProducer.ProduceSync(ctx, recs...)
}

// answers takes the answers sent so far, checked against the contract.
func (e *env) answers(t *testing.T) map[string]*lifecyclev1.ErasureOutcome {
	t.Helper()
	out := map[string]*lifecyclev1.ErasureOutcome{}
	for _, r := range e.prod.take() {
		if r.Topic != content.TopicErasureOutcome {
			continue
		}
		var m lifecyclev1.ErasureOutcome
		if err := proto.Unmarshal(r.Value, &m); err != nil {
			t.Fatal(err)
		}
		if err := conformance.ErasureOutcome(&m, conformance.Options{Production: true}); err != nil {
			t.Error(err)
		}
		if string(r.Key) != m.RequestId+":tks" {
			t.Errorf("answer key %q for request %q", r.Key, m.RequestId)
		}
		if bytes.Contains(r.Value, []byte("7001")) || bytes.Contains(r.Value, []byte("erased:")) {
			t.Error("an answer names the subject or the replacement")
		}
		out[m.RequestId] = &m
	}
	return out
}

func (e *env) handle(t *testing.T, id, subjectID, replacement string) {
	t.Helper()
	r := request(subjectID, replacement)
	var m lifecyclev1.Erasure
	_ = proto.Unmarshal(r.Value, &m)
	m.RequestId = id
	m.Platform, _, _ = strings.Cut(subjectID, ":")
	r.Value, _ = proto.Marshal(&m)
	in := &erasure.Inbox{DB: e.db, Secret: secret, Options: conformance.Options{Production: true}}
	if err := in.Handle(context.Background(), r); err != nil {
		t.Fatal(err)
	}
}

func (e *env) applier(mode string, p content.Producer) *erasure.Applier {
	return &erasure.Applier{DB: e.db, Secret: secret, Mode: mode, Content: e.ce, Producer: p,
		Options: conformance.Options{Production: true}}
}

func (e *env) sweep(t *testing.T) {
	t.Helper()
	e.exec(t, `UPDATE media SET status = 'deleted' WHERE status = 'ready' AND delete_after <= now()`)
}

func later() time.Time { return time.Now().Add(11 * time.Minute) }

// Requests are answered only when applied: refused ones at once (those
// refused in record mode too), the others after the recheck, once the
// subject's files are deleted and the answer is written.
func TestOutcomes(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.seed(t, time.Now().UTC().Add(-time.Hour).Truncate(time.Second))
	e.handle(t, "held", "tt:account:7001", rep)
	e.handle(t, "nothing", "tt:account:5", "tt:account:erased:bb")
	e.handle(t, "taken", "tt:account:6", "tt:account:erased:bb")
	e.handle(t, "invalid", "tt:account:notanumber", "tt:account:erased:cc")
	e.handle(t, "other", "ig:account:5", "ig:account:erased:aa")
	e.handle(t, "tt:account:9", "tt:account:notanumber", "tt:account:erased:dd") // names a subject: not answerable

	if err := e.applier(erasure.ModeRecord, e.prod).Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if got := e.answers(t); len(got) != 0 {
		t.Fatalf("record mode answered %v", got)
	}

	p := &flaky{fakeProducer: e.prod}
	app := e.applier(erasure.ModeApply, p)
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	got := e.answers(t)
	if len(got) != 2 || got["taken"].GetReason() != lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_REPLACEMENT_TAKEN ||
		got["invalid"].GetReason() != lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_INVALID ||
		got["invalid"].GetResult() != lifecyclev1.ErasureResult_ERASURE_RESULT_REFUSED {
		t.Fatalf("after the first pass: %v", got)
	}

	// The subject's picture is still stored: only the other is answered.
	app.Now = later
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if got = e.answers(t); len(got) != 1 || got["nothing"].GetResult() != lifecyclev1.ErasureResult_ERASURE_RESULT_NOTHING_HELD {
		t.Fatalf("before the sweeper: %v", got)
	}
	e.sweep(t)
	p.down = true
	if err := app.Tick(ctx); err == nil {
		t.Fatal("an answer that was not sent is no error")
	}
	if n := e.one(t, `SELECT count(*) FROM erasures WHERE request_id = 'held' AND pending_user_id IS NOT NULL`); n != 1 {
		t.Fatal("finished without its answer sent")
	}
	p.down = false
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if got = e.answers(t); len(got) != 1 || got["held"].GetResult() != lifecyclev1.ErasureResult_ERASURE_RESULT_DONE {
		t.Fatalf("after the sweeper: %v", got)
	}
	if n := e.one(t, `SELECT count(*) FROM erasures WHERE pending_user_id IS NOT NULL OR pending_names IS NOT NULL`); n != 0 {
		t.Error("a finished request still names its subject")
	}
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if got = e.answers(t); len(got) != 0 {
		t.Errorf("answered twice: %v", got)
	}

	// A replay answers again, the same.
	e.handle(t, "held", "tt:account:7001", rep)
	e.handle(t, "taken", "tt:account:6", "tt:account:erased:bb")
	for range 2 {
		if err := app.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got = e.answers(t); len(got) != 2 || got["held"].GetResult() != lifecyclev1.ErasureResult_ERASURE_RESULT_DONE {
		t.Errorf("a replay: %v", got)
	}
}

func sound(id int64, author string, original bool, at time.Time) *ttv1.Music {
	return &ttv1.Music{Obs: obs(at, fmt.Sprint(id, author)), MusicId: id, Title: "sound of " + author, AuthorName: author,
		Original: proto.Bool(original), DurationMs: 9000, CoverMediaId: fmt.Sprintf("00000000-0000-5000-8000-%012d", id)}
}

func soundCover(id int64, at time.Time) *ttv1.Media {
	return &ttv1.Media{Obs: obs(at, fmt.Sprint("c", id)), MediaId: fmt.Sprintf("00000000-0000-5000-8000-%012d", id),
		Kind: ttv1.MediaKind_MEDIA_KIND_MUSIC_COVER, Variant: "original", MusicId: proto.Int64(id), SourceUrl: "https://example.org/s.jpg"}
}

// The subject's original sounds lose their name, title and cover, and no
// later record brings them back; other people's and licensed ones stay.
func TestSounds(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	t0 := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	e.seed(t, t0)
	with := func(p *ttv1.Post, m int64) *ttv1.Post { p.MusicId = proto.Int64(m); return p }
	mine := []proto.Message{
		sound(501, "Nick subject", true, t0), soundCover(501, t0), with(post(21, subject, t0, "a"), 501),
		sound(502, "Nick other", true, t0), soundCover(502, t0), with(post(22, subject, t0, "b"), 502),
		sound(503, "Nick subject", false, t0), with(post(23, subject, t0, "c"), 503),
	}
	if err := e.sink.Write(ctx, mine); err != nil {
		t.Fatal(err)
	}
	e.exec(t, `UPDATE media SET status = 'stored', s3_bucket = 'b', s3_key = 'tks/s' WHERE music_id = 501`)
	e.prod.take()
	e.handle(t, "req", "tt:account:7001", rep)
	app := e.applier(erasure.ModeApply, e.prod)
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	named := func(id int64) int64 {
		return e.one(t, `SELECT count(*) FROM music WHERE music_id = $1 AND (title IS NOT NULL AND title <> '' OR author_name IS NOT NULL AND author_name <> '' OR cover_media_id IS NOT NULL)`, id)
	}
	audio := func(recs []*kgo.Record) map[string]*contentv1.Audio {
		out := map[string]*contentv1.Audio{}
		for _, r := range recs {
			if r.Topic == "content.audio.v1" {
				var a contentv1.Audio
				if err := proto.Unmarshal(r.Value, &a); err != nil {
					t.Fatal(err)
				}
				out[a.Envelope.Id] = &a
			}
		}
		return out
	}
	recs := e.prod.take()
	if named(501) != 0 || named(502) != 1 || named(503) != 1 {
		t.Errorf("named after the erasure: own %d, another's %d, licensed %d", named(501), named(502), named(503))
	}
	a := audio(recs)
	if len(a) != 1 || a["tt:audio:501"] == nil || strings.Contains(a["tt:audio:501"].String(), "subject") {
		t.Errorf("sounds sent again: %v", a)
	}
	if n := e.one(t, `SELECT count(*) FROM media WHERE music_id = 501 AND status = 'ready' AND delete_after <= now() AND source_url IS NULL`); n != 1 {
		t.Error("the sound's cover is not up for deletion")
	}

	// The sounds come again, with other people's posts too; and one tks
	// never saw comes first with the subject's own post.
	t1 := time.Now().UTC().Truncate(time.Second)
	again := []proto.Message{
		sound(501, "Nick subject", true, t1), soundCover(501, t1), with(post(24, other, t1, "d"), 501),
		sound(504, "New name", true, t1), soundCover(504, t1), with(post(25, subject, t1, "e"), 504),
		sound(505, "New name", false, t1), with(post(26, subject, t1, "f"), 505),
	}
	if err := e.sink.Write(ctx, again); err != nil {
		t.Fatal(err)
	}
	if named(501) != 0 || named(504) != 0 || named(505) != 1 {
		t.Errorf("named after a later crawl: %d, new %d, licensed %d", named(501), named(504), named(505))
	}
	for _, r := range e.prod.take() {
		if r.Topic == "content.audio.v1" && string(r.Key) != "tt:audio:505" && bytes.Contains(r.Value, []byte("name")) {
			t.Errorf("%s sent with its name", r.Key)
		}
	}
	// A sound stored before its post arrives.
	if err := e.sink.Write(ctx, []proto.Message{sound(506, "New name", true, t1)}); err != nil {
		t.Fatal(err)
	}
	e.prod.take()
	if err := e.sink.Write(ctx, []proto.Message{with(post(27, subject, t1, "g"), 506)}); err != nil {
		t.Fatal(err)
	}
	if named(506) != 0 {
		t.Error("a sound stored before the subject's post keeps its name")
	}
	if a := audio(e.prod.take()); a["tt:audio:506"] == nil || a["tt:audio:506"].GetTitle() != "" {
		t.Errorf("it was not sent again: %v", a)
	}
	sup := &erasure.Suppressor{DB: e.db, Secret: secret}
	for id, want := range map[int64]bool{501: true, 502: false, 504: true} {
		if drop, err := sup.Media(ctx, soundCover(id, t1)); err != nil || drop != want {
			t.Errorf("downloader, cover of %d: drop %v (%v)", id, drop, err)
		}
	}
}

// Kept raw answers naming the subject lose the subject and keep the rest;
// one that can't be cleaned is deleted; other answers, text people wrote
// and other services' objects stay; later answers are cleaned before they
// are kept.
func TestRawAnswers(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	srv := httptest.NewServer(gofakes3.New(s3mem.New()).Server())
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	s3, err := s3x.Open(ctx, u.Host, "k", "secretsecret", "us-east-1", false, "raw")
	if err != nil {
		t.Fatal(err)
	}
	put := func(key string, lines ...string) {
		var b bytes.Buffer
		w, _ := zstd.NewWriter(&b)
		_, _ = io.WriteString(w, strings.Join(lines, "\n")+"\n")
		_ = w.Close()
		if _, err := s3.PutObject(ctx, "raw", key, &b, int64(b.Len()), minio.PutObjectOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	read := func(prefix string) map[string]string {
		out := map[string]string{}
		for o := range s3.ListObjects(ctx, "raw", minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
			ob, _ := s3.GetObject(ctx, "raw", o.Key, minio.GetObjectOptions{})
			zr, _ := zstd.NewReader(ob)
			b, err := io.ReadAll(zr)
			if err != nil {
				t.Fatal(err)
			}
			out[o.Key] = string(b)
		}
		return out
	}
	e.seed(t, time.Now().UTC().Add(-time.Hour).Truncate(time.Second))
	others := []string{`{"id":"17001"}`, `{"subject":"x"}`, `{"text":"see <!-- @subject2"}`, `{"body":{"desc":"written by a person: @subject"}}`}
	put("tks/keep/a", append([]string{
		`{"body":{"comments":[{"cid":"505","text":"hi","user":{"uid":"7001","nickname":"Nick subject","avatar_thumb":{"uri":"x"}}},{"cid":"6","text":"hello","user":{"uid":"8002","nickname":"C"}}]}}`,
	}, others...)...)
	put("tks/keep/b", `{"text":"<html>challenge for /@subject</html>"}`)
	put("igs/keep/a", `{"id":7001}`)
	e.handle(t, "raw", "tt:account:7001", rep)
	e.handle(t, "none", "tt:account:5", "tt:account:erased:bb")
	app := e.applier(erasure.ModeApply, e.prod)
	app.Raw = &erasure.RawStore{S3: s3, Bucket: "raw", Prefixes: []string{""}}
	if err := app.Tick(ctx); err == nil {
		t.Fatal("read the whole shared bucket")
	}
	app.Raw.Prefixes = []string{"tks/keep/", "tks/30d/"}
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	got := read("")
	entry := erasure.NewEntry(secret, rep)
	want := fmt.Sprintf(`{"body":{"comments":[{"cid":"505","text":"hi","user":{"uid":"%d"}},{"cid":"6","text":"hello","user":{"nickname":"C","uid":"8002"}}]}}`, entry.StandIn) +
		"\n" + strings.Join(others, "\n") + "\n"
	if len(got) != 2 || got["tks/keep/a"] != want || got["igs/keep/a"] != `{"id":7001}`+"\n" {
		t.Errorf("raw answers after the erasure: %v\nwant %s", got, want)
	}

	// The crawler's sink.
	sink := rawsink.New(s3, "raw")
	sink.KeepPrefix, sink.RestPrefix = "tks/keep/", "tks/30d/"
	sink.Filter = (&erasure.Suppressor{DB: e.db, Secret: secret}).RawLines
	sink.Capture(ctx, "q", detect.OK, []byte(`{"id":"7001"}`), nil)
	sink.Capture(ctx, "q", detect.OK, []byte(`{"id":"8001"}`), nil)
	sink.Capture(ctx, "q", detect.OK, []byte(`<html>blocked</html>`), map[string]any{"secUid": "sec-subject"})
	sink.Capture(ctx, "q", detect.OK, []byte(`{"n":1}`), map[string]any{"username": "subject"})
	sink.Capture(ctx, "q", detect.OK, []byte(`{"userInfo":{"user":{"id":"9009","uniqueId":"subject","nickname":"Someone new"}}}`), nil)
	sink.FlushAll(ctx)
	kept := read("tks/30d/")
	for _, v := range kept {
		// The handle has another owner now in the last one, which stays whole.
		if strings.Contains(v, "7001") || strings.Contains(v, "sec-subject") || strings.Count(v, `subject`) != 1 ||
			!strings.Contains(v, "Someone new") || !strings.Contains(v, "8001") || !strings.Contains(v, `"username":"`+rep) {
			t.Errorf("the sink kept %s", v)
		}
	}
	if len(kept) != 1 {
		t.Errorf("sink objects: %v", kept)
	}

	// One written while the first pass ran goes at the recheck.
	put("tks/keep/c", `{"uniqueId":"subject"}`)
	e.sweep(t)
	app.Now = later
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if got := read("tks/keep/c")["tks/keep/c"]; !strings.Contains(got, rep) || strings.Contains(got, "subject") {
		t.Errorf("the recheck left %s", got)
	}
	ans := e.answers(t)
	if ans["raw"].GetResult() != lifecyclev1.ErasureResult_ERASURE_RESULT_DONE || ans["none"].GetResult() != lifecyclev1.ErasureResult_ERASURE_RESULT_NOTHING_HELD {
		t.Errorf("answers %v", ans)
	}
}

// Erasing someone who only used a sound leaves its cover alone; the cover of
// a sound the erased account made goes even if someone else's post showed it
// first. The published account follows the same rule.
func TestSoundCoverOwner(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	t0 := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	e.seed(t, t0)
	with := func(p *ttv1.Post, m int64) *ttv1.Post { p.MusicId = proto.Int64(m); return p }
	owned := func(m *ttv1.Media, id int64) *ttv1.Media { m.UserId = id; return m }
	again := soundCover(702, t0.Add(2*time.Minute))
	again.SourceUrl = "https://example.org/s3.jpg"
	mine := owned(soundCover(702, t0.Add(time.Minute)), subject)
	mine.SourceUrl = "https://example.org/s2.jpg"
	for _, batch := range [][]proto.Message{
		// 701 is another's, used by the subject; 702 the subject's, seen
		// first on another's post, then on their own, then on another's.
		{sound(701, "Nick other", true, t0), soundCover(701, t0), with(post(31, subject, t0, "a"), 701)},
		{sound(702, "Nick subject", true, t0), soundCover(702, t0), with(post(32, other, t0, "b"), 702)},
		{mine, with(post(33, subject, t0, "c"), 702)},
		{again},
	} {
		if err := e.sink.Write(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	// The account the ready events carry.
	if n := e.one(t, `SELECT count(*) FROM media WHERE music_id = 701 AND user_id IS NULL OR music_id = 702 AND user_id = 7001`); n != 2 {
		t.Error("the covers' accounts are not their makers'")
	}
	f := content.StoredFile{MediaID: soundCover(701, t0).MediaId, Kind: ttv1.MediaKind_MEDIA_KIND_MUSIC_COVER, MusicID: proto.Int64(701)}
	if m := content.MediaReady(f, 1, content.Handoff{}); m.GetAccountId() != "" || m.GetOwnerId() != "tt:audio:701" {
		t.Errorf("ready event of a cover without a maker: %v", m)
	}
	e.exec(t, `UPDATE media SET status = 'stored', s3_bucket = 'b', s3_key = 'tks/' || music_id WHERE music_id IN (701, 702)`)
	e.handle(t, "req", "tt:account:7001", rep)
	if err := e.applier(erasure.ModeApply, e.prod).Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.one(t, `SELECT count(*) FROM media WHERE music_id = 701 AND status = 'stored' AND source_url IS NOT NULL`); n != 1 {
		t.Error("the cover of a sound the subject only used is going")
	}
	if n := e.one(t, `SELECT count(*) FROM media WHERE music_id = 702 AND status = 'ready' AND delete_after <= now()`); n != 1 {
		t.Error("the cover of the subject's own sound stays")
	}
}
