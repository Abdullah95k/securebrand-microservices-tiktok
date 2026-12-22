package erasure_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/store"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/erasure"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/persist"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

var secret = []byte("tks-test-secret")

// The subject (7001, "subject"), another account (8001, "other") and a
// commenter (8002, "commenter"); every name here is made up.
const (
	subject   = int64(7001)
	other     = int64(8001)
	commenter = int64(8002)
	rep       = "tt:account:erased:0d9f4c2a"
)

type fakeProducer struct{ recs []*kgo.Record }

func (f *fakeProducer) Topic(base string) string { return base }
func (f *fakeProducer) ProduceSync(_ context.Context, recs ...*kgo.Record) error {
	f.recs = append(f.recs, recs...)
	return nil
}

func (f *fakeProducer) take() []*kgo.Record {
	out := f.recs
	f.recs = nil
	return out
}

func obs(at time.Time, hash string) *commonv1.Observation {
	return &commonv1.Observation{ObservedAt: timestamppb.New(at), ContentHash: []byte(hash)}
}

func person(id int64, name string) *ttv1.Person {
	return &ttv1.Person{AuthorKey: emit.AuthorKey(secret, id), UserId: proto.Int64(id), SecUid: "sec-" + name,
		Username: name, Nickname: "Nick " + name, AvatarUrl: "https://example.org/" + name + ".jpg", Verified: proto.Bool(false)}
}

func mention(offset int32, id int64, name string) *ttv1.TextRange {
	return &ttv1.TextRange{Offset: offset, Length: int32(len(name) + 1), Type: "mention", Name: name, Person: person(id, name)}
}

var created = time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)

func post(id, owner int64, at time.Time, caption string, rs ...*ttv1.TextRange) *ttv1.Post {
	return &ttv1.Post{Obs: obs(at, caption), PostId: id, UserId: owner, Kind: ttv1.PostKind_POST_KIND_VIDEO,
		CreatedAt: timestamppb.New(created.Add(time.Duration(id) * time.Hour)), Caption: caption, TextRanges: rs,
		Status: ttv1.PostStatus_POST_STATUS_VISIBLE, DiscoveredVia: ttv1.DiscoveredVia_DISCOVERED_VIA_LIST, Counts: &ttv1.PostCounts{Plays: proto.Int64(10), Likes: proto.Int64(2)}}
}

func comment(id int64, p *ttv1.Post, author *ttv1.Person, at time.Time, text string, rs ...*ttv1.TextRange) *ttv1.Comment {
	return &ttv1.Comment{Obs: obs(at, text), CommentId: id, PostId: p.PostId, UserId: p.UserId, PostCreatedAt: p.CreatedAt,
		Author: author, Text: text, TextRanges: rs, CreatedAt: timestamppb.New(p.CreatedAt.AsTime().Add(time.Minute)),
		LikeCount: proto.Int64(1), Status: ttv1.CommentStatus_COMMENT_STATUS_VISIBLE}
}

func account(id int64, name string, at time.Time) *ttv1.Account {
	return &ttv1.Account{Obs: obs(at, name), UserId: id, SecUid: "sec-" + name, Username: name, Nickname: "Nick " + name,
		Bio: "bio of " + name, AuthorKey: emit.AuthorKey(secret, id), Source: ttv1.AccountSource_ACCOUNT_SOURCE_PROFILE_PAGE,
		Status: ttv1.AccountStatus_ACCOUNT_STATUS_ACTIVE, Verified: proto.Bool(false),
		Counts: &ttv1.AccountCounts{Followers: proto.Int64(5), Videos: proto.Int64(1), Exact: true}}
}

type env struct {
	db   *pgxpool.Pool
	prod *fakeProducer
	ce   *content.Emitter
	sink persist.Sink
}

func newEnv(t *testing.T) *env {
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
	if _, err := ttstore.EnsurePartitions(ctx, db, time.Now().UTC(),
		store.PartitionWindow{MonthsBack: 3, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	prod := &fakeProducer{}
	ce := &content.Emitter{DB: db, Producer: prod, Options: conformance.Options{Production: true}, Follows: true}
	w := &persist.Writer{DB: db, Erasure: &erasure.Suppressor{DB: db, Secret: secret}}
	return &env{db: db, prod: prod, ce: ce, sink: persist.Sink{W: w, Content: ce}}
}

func (e *env) one(t *testing.T, q string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := e.db.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func (e *env) exec(t *testing.T, q string, args ...any) {
	t.Helper()
	if _, err := e.db.Exec(context.Background(), q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func request(subjectID, replacement string) *kgo.Record {
	m := &lifecyclev1.Erasure{EventId: "ev-1", RequestId: "req-1", Platform: "tt",
		SubjectType: lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT, SubjectId: subjectID, OwnerOrderRef: "D-098/r-1",
		RequestedAt: timestamppb.Now(), Scope: lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA, ReplacementId: replacement}
	b, _ := proto.Marshal(m)
	return &kgo.Record{Topic: erasure.Topic, Key: []byte(subjectID), Value: b}
}

// seed writes the subject's account, posts, comments, mentions and
// pictures through the persister, as a crawl would.
func (e *env) seed(t *testing.T, at time.Time) {
	t.Helper()
	ctx := context.Background()
	p1 := post(1, subject, at, "my video @other", mention(9, other, "other"))
	p2 := post(2, other, at, "hello @subject", mention(6, subject, "subject"))
	msgs := []proto.Message{
		account(subject, "subject", at), account(other, "other", at), p1, p2,
		comment(10, p2, person(subject, "subject"), at, "nice one"),
		comment(11, p1, person(commenter, "commenter"), at, "hi @subject", mention(3, subject, "subject")),
		comment(12, p2, person(commenter, "commenter"), at, "plain"),
		&ttv1.Media{Obs: obs(at, "av"), MediaId: "11111111-1111-5111-8111-111111111111", Kind: ttv1.MediaKind_MEDIA_KIND_AVATAR,
			Variant: "original", UserId: subject, SourceUrl: "https://example.org/a.jpg"},
		&ttv1.Media{Obs: obs(at, "cav"), MediaId: "22222222-2222-5222-8222-222222222222", Kind: ttv1.MediaKind_MEDIA_KIND_AVATAR,
			Variant: "original", AuthorKey: emit.AuthorKey(secret, subject), SourceUrl: "https://example.org/c.jpg"},
		&ttv1.Media{Obs: obs(at, "cover"), MediaId: "33333333-3333-5333-8333-333333333333", Kind: ttv1.MediaKind_MEDIA_KIND_COVER,
			Variant: "original", UserId: subject, PostId: proto.Int64(1), SourceUrl: "https://example.org/v.jpg"},
		// The subject on the other account's followers list, and the
		// commenter on the subject's.
		&ttv1.Follow{Obs: obs(at, "f1"), UserId: other, Direction: ttv1.FollowDirection_FOLLOW_DIRECTION_FOLLOWER,
			Person: person(subject, "subject"), VideoCount: proto.Int64(4)},
		&ttv1.Follow{Obs: obs(at, "f2"), UserId: subject, Direction: ttv1.FollowDirection_FOLLOW_DIRECTION_FOLLOWER,
			Person: person(commenter, "commenter")},
	}
	if err := e.sink.Write(ctx, msgs); err != nil {
		t.Fatal(err)
	}
	// The account avatar was downloaded and handed over; tks monitors the
	// account and knows where it came from.
	e.exec(t, `UPDATE media SET status = 'ready', s3_bucket = 'b', s3_key = 'tks/a', delete_after = now() + interval '3 days'
		WHERE media_id = '11111111-1111-5111-8111-111111111111'`)
	e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at) VALUES ('sec:sec-subject', $1, 3600, now())`, subject)
	e.exec(t, `INSERT INTO account_sources (account_ref, how, via, user_id, first_at, last_at) VALUES ('u:subject', 'mention', '', $1, now(), now())`, subject)
	e.prod.take()
}

// tables lists every bigint column of schema tt but erasures'.
func (e *env) bigintColumns(t *testing.T) [][2]string {
	t.Helper()
	rows, err := e.db.Query(context.Background(), `SELECT c.table_name, c.column_name FROM information_schema.columns c
		JOIN information_schema.tables tb ON tb.table_schema = c.table_schema AND tb.table_name = c.table_name
		WHERE c.table_schema = 'tt' AND c.data_type = 'bigint' AND tb.table_type = 'BASE TABLE'
		  AND c.table_name <> 'erasures' AND c.table_name NOT LIKE '%\_p__' AND c.table_name NOT LIKE '%\_20%'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out [][2]string
	for rows.Next() {
		var tb, col string
		if err := rows.Scan(&tb, &col); err != nil {
			t.Fatal(err)
		}
		out = append(out, [2]string{tb, col})
	}
	return out
}

// names reports which tables still hold the subject's id.
func (e *env) naming(t *testing.T, id int64) []string {
	t.Helper()
	var out []string
	for _, c := range e.bigintColumns(t) {
		if e.one(t, `SELECT count(*) FROM `+c[0]+` WHERE `+c[1]+` = $1`, id) > 0 {
			out = append(out, c[0]+"."+c[1])
		}
	}
	return out
}

// An erasure request is recorded, counted in record mode without changing
// anything, then applied: the profile, history, person record, pictures,
// schedule and sources go; posts and comments stay with their text, under
// the stand-in in schema tt and the replacement on the contract topics;
// the subject's account keys are tombstoned; a later crawl of the subject
// is rewritten; the recheck drops the subject's id; a replay changes
// nothing.
func TestErasure(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	t0 := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	e.seed(t, t0)
	key := emit.AuthorKey(secret, subject)
	entry := erasure.NewEntry(secret, rep)

	in := &erasure.Inbox{DB: e.db, Secret: secret, Options: conformance.Options{Production: true}}
	if err := in.Handle(ctx, request("tt:account:7001", rep)); err != nil {
		t.Fatal(err)
	}
	if n := e.one(t, `SELECT count(*) FROM erasures WHERE subject_key = $1 AND pending_user_id = $2 AND stand_in_user_id = $3`,
		key, subject, entry.StandIn); n != 1 {
		t.Fatalf("recorded requests: %d", n)
	}

	// Record mode: counted, nothing changed.
	rec := &erasure.Applier{DB: e.db, Secret: secret, Mode: erasure.ModeRecord, Content: e.ce}
	if err := rec.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.one(t, `SELECT (counts->>'accounts.deleted')::bigint FROM erasures WHERE subject_key = $1`, key); n != 1 {
		t.Errorf("record mode counted %d account rows to delete", n)
	}
	if n := e.one(t, `SELECT count(*) FROM accounts WHERE user_id = $1`, subject); n != 1 {
		t.Fatal("record mode changed data")
	}
	if n := e.one(t, `SELECT count(*) FROM erasures WHERE applied_at IS NOT NULL`); n != 0 {
		t.Fatal("record mode applied")
	}
	if len(e.prod.take()) != 0 {
		t.Error("record mode sent records")
	}

	// Apply.
	app := &erasure.Applier{DB: e.db, Secret: secret, Mode: erasure.ModeApply, Content: e.ce,
		Producer: e.prod, Options: conformance.Options{Production: true}}
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for q, want := range map[string]int64{
		`SELECT count(*) FROM accounts WHERE user_id = 7001`:                                0,
		`SELECT count(*) FROM account_usernames WHERE user_id = 7001`:                       0,
		`SELECT count(*) FROM account_snapshots WHERE user_id = 7001`:                       0,
		`SELECT count(*) FROM account_schedule WHERE account_ref = 'sec:sec-subject'`:       0,
		`SELECT count(*) FROM account_sources WHERE account_ref = 'u:subject'`:              0,
		`SELECT count(*) FROM accounts WHERE user_id = 8001`:                                1,
		`SELECT count(*) FROM people WHERE username = 'subject' OR sec_uid = 'sec-subject'`: 0,
		`SELECT count(*) FROM people WHERE username = 'commenter'`:                          1,
		`SELECT count(*) FROM posts`:                                                        2,
		`SELECT count(*) FROM comments`:                                                     3,
		`SELECT count(*) FROM posts WHERE caption = 'hello @subject'`:                       1,
		`SELECT count(*) FROM comments WHERE text = 'hi @subject'`:                          1,
		// The mention's text stays as written; who it was does not.
		`SELECT count(*) FROM posts WHERE text_ranges::text ~ 'sec-subject|Nick subject|7001|subject\.jpg'`:                     0,
		`SELECT count(*) FROM comments WHERE text_ranges::text ~ 'sec-subject|Nick subject|7001|subject\.jpg'`:                  0,
		`SELECT count(*) FROM media WHERE media_id = '22222222-2222-5222-8222-222222222222'`:                                    0,
		`SELECT count(*) FROM media WHERE kind = 'avatar' AND delete_after <= now() AND user_id IS NULL AND source_url IS NULL`: 1,
	} {
		if got := e.one(t, q); got != want {
			t.Errorf("%s: %d, want %d", q, got, want)
		}
	}
	if n := e.one(t, `SELECT count(*) FROM posts WHERE post_id = 1 AND user_id = $1`, entry.StandIn); n != 1 {
		t.Error("the subject's post is not under the stand-in")
	}
	if n := e.one(t, `SELECT count(*) FROM comments WHERE comment_id = 10 AND author_key = $1 AND author_user_id = $2`,
		entry.StandInKey, entry.StandIn); n != 1 {
		t.Error("the subject's comment is not under the stand-in")
	}
	if n := e.one(t, `SELECT count(*) FROM comments WHERE comment_id = 11 AND user_id = $1`, entry.StandIn); n != 1 {
		t.Error("a comment on the subject's post does not name the stand-in as the post's account")
	}
	if n := e.one(t, `SELECT count(*) FROM comments WHERE author_key = $1`, key); n != 0 {
		t.Error("a comment keeps the subject's author key")
	}
	// Only the pending request still names the subject, until the recheck.
	if got := e.naming(t, subject); len(got) != 0 {
		t.Errorf("tables still naming the subject: %v", got)
	}

	// The contract: the subject's posts and comments, and those mentioning
	// them, again with the replacement; tombstones for the account keys and
	// the pictures; the subject's id, handle and names nowhere.
	recs := e.prod.take()
	byTopic := map[string][]*kgo.Record{}
	for _, r := range recs {
		byTopic[r.Topic] = append(byTopic[r.Topic], r)
		for _, s := range []string{"subject", "sec-subject", "Nick subject"} {
			if bytes.Contains(r.Value, []byte(s)) && !strings.Contains(string(r.Value), "@subject") {
				t.Errorf("%s record %s carries %q", r.Topic, r.Key, s)
			}
		}
		if bytes.Contains(r.Value, []byte("tt:account:7001")) {
			t.Errorf("%s record %s names the subject", r.Topic, r.Key)
		}
	}
	tomb := map[string]bool{}
	for _, r := range recs {
		if r.Value == nil {
			tomb[r.Topic+"|"+string(r.Key)] = true
		}
	}
	for _, k := range []string{"content.account.v1|tt:account:7001", "content.account_snapshot.v1|tt:account:7001",
		"content.media.v1|tt:media:11111111-1111-5111-8111-111111111111", "content.follow.v1|tt:account:7001"} {
		if !tomb[k] {
			t.Errorf("no tombstone %s (got %v)", k, tomb)
		}
	}
	posts := map[string]*contentv1.Post{}
	for _, r := range byTopic["content.post.v1"] {
		var p contentv1.Post
		if err := proto.Unmarshal(r.Value, &p); err != nil {
			t.Fatal(err)
		}
		posts[p.Envelope.Id] = &p
	}
	if p := posts["tt:post:1"]; p == nil {
		t.Errorf("the subject's post was not sent again (%d posts)", len(posts))
	} else {
		if p.AccountId != rep || p.Account.GetId() != rep || p.Account.GetHandle() != "" || p.Url != "" {
			t.Errorf("subject's post: account %q ref %v url %q", p.AccountId, p.Account, p.Url)
		}
		if p.Text.GetText() != "my video @other" {
			t.Errorf("subject's post text %q", p.Text.GetText())
		}
		if p.Envelope.Version <= t0.UnixMicro() {
			t.Error("the post went out without a higher version")
		}
	}
	if p := posts["tt:post:2"]; p == nil {
		t.Error("the post mentioning the subject was not sent again")
	} else if len(p.Mentions) != 1 || p.Mentions[0].Id != rep || p.Mentions[0].Handle != "" || p.Text.GetText() != "hello @subject" {
		t.Errorf("mentioning post: text %q mentions %v", p.Text.GetText(), p.Mentions)
	}
	comments := map[string]*contentv1.Comment{}
	for _, r := range byTopic["content.comment.v1"] {
		var c contentv1.Comment
		if err := proto.Unmarshal(r.Value, &c); err != nil {
			t.Fatal(err)
		}
		comments[c.Envelope.Id] = &c
	}
	if c := comments["tt:comment:10"]; c == nil || c.Author.GetAccount().GetId() != rep || c.Author.GetAccount().GetHandle() != "" ||
		c.Author.GetAccount().GetPictureUrl() != "" || c.Text.GetText() != "nice one" {
		t.Errorf("the subject's comment: %v", c)
	}
	if c := comments["tt:comment:11"]; c == nil || c.AccountId != rep || c.Author.GetAccount().GetHandle() != "commenter" {
		t.Errorf("a comment on the subject's post: %v", c)
	}
	follows := map[string]*contentv1.Follow{}
	for _, r := range byTopic["content.follow.v1"] {
		if r.Value == nil {
			continue
		}
		var f contentv1.Follow
		if err := proto.Unmarshal(r.Value, &f); err != nil {
			t.Fatal(err)
		}
		follows[f.Envelope.Id+" "+f.Person.GetId()] = &f
	}
	if f := follows["tt:account:8001 "+rep]; f == nil || f.Person.GetHandle() != "" || f.PersonPosts != nil {
		t.Errorf("the subject on another account's list: %v (all %v)", f, follows)
	}
	if f := follows[rep+" tt:account:8002"]; f == nil || f.Person.GetHandle() != "commenter" {
		t.Errorf("the subject's own list: %v", f)
	}
	if n := e.one(t, `SELECT count(*) FROM content_state WHERE id LIKE '%tt:account:7001%'`); n != 0 {
		t.Errorf("%d gate rows name the subject", n)
	}

	// A later crawl: the profile and picture are dropped, the post and the
	// comment go in under the stand-in.
	t1 := time.Now().UTC().Truncate(time.Second)
	later := []proto.Message{account(subject, "subject", t1), post(3, subject, t1, "new one"),
		comment(13, post(2, other, t1, ""), person(subject, "subject"), t1, "again"),
		&ttv1.Media{Obs: obs(t1, "av2"), MediaId: "44444444-4444-5444-8444-444444444444", Kind: ttv1.MediaKind_MEDIA_KIND_AVATAR,
			Variant: "original", UserId: subject}}
	if err := e.sink.Write(ctx, later); err != nil {
		t.Fatal(err)
	}
	if got := e.naming(t, subject); len(got) != 0 {
		t.Errorf("a later crawl stored the subject: %v", got)
	}
	if n := e.one(t, `SELECT count(*) FROM posts WHERE post_id = 3 AND user_id = $1`, entry.StandIn); n != 1 {
		t.Error("a later post is not under the stand-in")
	}
	if n := e.one(t, `SELECT count(*) FROM people WHERE username = 'subject' OR user_id < 0`); n != 0 {
		t.Error("a later comment stored a person record for the subject")
	}
	if n := e.one(t, `SELECT count(*) FROM media WHERE media_id = '44444444-4444-5444-8444-444444444444'`); n != 0 {
		t.Error("a later profile picture was stored")
	}
	for _, r := range e.prod.take() {
		if bytes.Contains(r.Value, []byte("Nick subject")) || bytes.Contains(r.Value, []byte("tt:account:7001")) {
			t.Errorf("a later crawl sent the subject on %s", r.Topic)
		}
	}
	// The downloader drops the subject's pictures too.
	sup := &erasure.Suppressor{DB: e.db, Secret: secret}
	if drop, err := sup.Media(ctx, &ttv1.Media{Kind: ttv1.MediaKind_MEDIA_KIND_AVATAR, AuthorKey: key}); err != nil || !drop {
		t.Errorf("downloader: commenter avatar of the subject not dropped (%v)", err)
	}

	// The recheck, after the delay: the subject's id leaves tt.erasures.
	e.exec(t, `UPDATE media SET status = 'deleted', deleted_at = now() WHERE status = 'ready' AND delete_after <= now()`) // the sweeper
	app.Now = func() time.Time { return time.Now().Add(11 * time.Minute) }
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.one(t, `SELECT count(*) FROM erasures WHERE pending_user_id IS NULL AND rechecked_at IS NOT NULL`); n != 1 {
		t.Error("the recheck did not finish the request")
	}

	// A replay of the topic (a restore): recorded again, applied again,
	// nothing left to change, nothing new sent but the tombstones.
	if err := in.Handle(ctx, request("tt:account:7001", rep)); err != nil {
		t.Fatal(err)
	}
	app.Now = nil
	if err := app.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.one(t, `SELECT coalesce(sum(v::bigint), 0) FROM erasures, jsonb_each_text(counts) AS j(k, v)`); n != 0 {
		t.Errorf("a replay changed %d rows", n)
	}
	for _, r := range e.prod.take() {
		if r.Value != nil && r.Topic != content.TopicErasureOutcome {
			t.Errorf("a replay sent %s %s again", r.Topic, r.Key)
		}
	}
}

// Records that are not tks's are skipped; a replacement another subject
// already has is refused.
func TestInboxOutcomes(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	in := &erasure.Inbox{DB: e.db, Secret: secret, Options: conformance.Options{Production: true}}
	for _, r := range []*kgo.Record{
		{Value: nil}, // tombstone
		{Value: []byte{0xff, 0xff}},
		request("ig:account:5", "ig:account:erased:aa"),
		request("tt:account:5", "tt:account:erased:bb"),
		request("tt:account:6", "tt:account:erased:bb"), // the same replacement
		request("tt:account:notanumber", "tt:account:erased:cc"),
		request("tt:account:7", "tt:account:9"), // not a replacement
	} {
		if err := in.Handle(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	m := &lifecyclev1.Erasure{EventId: "e", RequestId: "r", SubjectType: lifecyclev1.SubjectType_SUBJECT_TYPE_PERSON,
		SubjectId: "person:4", OwnerOrderRef: "D-098/x", RequestedAt: timestamppb.Now(), Scope: lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA}
	b, _ := proto.Marshal(m)
	if err := in.Handle(ctx, &kgo.Record{Value: b}); err != nil {
		t.Fatal(err)
	}
	if n := e.one(t, `SELECT count(*) FROM erasures`); n != 1 {
		t.Errorf("recorded %d requests, want 1", n)
	}
}

// The stand-in is negative, stable, and the same for the same replacement.
func TestStandIn(t *testing.T) {
	a, b := erasure.StandIn(rep), erasure.StandIn(rep)
	if a >= 0 || a != b || erasure.StandIn(rep+"x") == a {
		t.Errorf("stand-ins %d %d", a, b)
	}
	if id, ok := erasure.SubjectUserID("tt:account:7001"); !ok || id != 7001 {
		t.Error("subject id")
	}
	for _, s := range []string{"tt:account:erased:x", "tt:account:-3", "ig:account:7", "tt:post:7"} {
		if _, ok := erasure.SubjectUserID(s); ok {
			t.Errorf("%s taken as a subject", s)
		}
	}
	if !erasure.ValidReplacement(rep) || erasure.ValidReplacement("tt:account:erased:") || erasure.ValidReplacement("tt:account:5") {
		t.Error("replacement check")
	}
	if !erasure.ValidMode("record") || erasure.ValidMode("delete") {
		t.Error("modes")
	}
}
