package scheduler

import (
	"context"
	"testing"
	"time"

	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/store"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/discovery"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/dispatch"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/topics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// Topic reads (owner D-027): the posts found by search or hashtag with
// enough comments are sent, most commented first, once each, as topic jobs
// whose root is the post's comments task; monitored accounts' own posts
// and posts already read are not; the source off reads none.
func TestTopicReads(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	prefix := testenv.TopicPrefix()
	if err := kafka.EnsureTopics(ctx, e.prod.Client(), prefix,
		[]kafka.TopicSpec{{Name: topics.Task(tkstaskv1.Kind_KIND_POST, tkstaskv1.Lane_LANE_P2), Partitions: 1}}, 1); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if _, err := ttstore.EnsurePartitions(ctx, e.db, now, store.PartitionWindow{MonthsBack: 1, MonthsAhead: 1, DaysBack: 2, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	e.exec(t, `INSERT INTO accounts (user_id, sec_uid, username, author_key) VALUES (51, 's51', 'topic.author', '\x51'), (52, 's52', NULL, '\x52')`)
	for _, p := range []struct {
		id, uid  int64
		via      string
		comments int64
	}{{9001, 51, "search", 40}, {9002, 51, "hashtag", 900}, {9003, 51, "list", 5000}, {9004, 51, "search", 2},
		{9005, 52, "search", 300}, {9006, 51, "hashtag", 10}} {
		e.exec(t, `INSERT INTO posts (created_at, post_id, user_id, kind, discovered_via, comment_count, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, $3, 'video', $4, $5, '\x00', $1, $1)`, now.Add(-time.Hour), p.id, p.uid, p.via, p.comments)
	}
	e.cfg.TT.Discovery.Enabled = true
	e.cfg.TT.Discovery.Topics.Batch, e.cfg.TT.Discovery.Topics.MaxRunning, e.cfg.TT.Discovery.Topics.MinComments = 2, 10, 5
	s := &Discovery{D: &discovery.Discoverer{DB: e.db, Cfg: e.cfg}, Dispatch: e.disp}
	client, err := discovery.EnsureClient(ctx, e.db, e.cfg.TT.Discovery.Client)
	if err != nil {
		t.Fatal(err)
	}
	s.client = client
	if err := s.topics(ctx); err != nil {
		t.Fatal(err)
	}
	var n int
	_ = e.db.QueryRow(ctx, `SELECT count(*) FROM topic_reads`).Scan(&n)
	if n != 0 {
		t.Fatalf("source off: %d read", n)
	}
	e.cfg.TT.Discovery.Sources = map[string]bool{SourceTopic: true}
	if err := s.topics(ctx); err != nil {
		t.Fatal(err)
	}
	// The batch of 2: 9002 and 9001 (9005's author has no username).
	rows, err := e.db.Query(ctx, `SELECT t.post_id, j.kind, j.mode, j.lane FROM topic_reads t JOIN jobs j USING (job_id) ORDER BY t.post_id`)
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for rows.Next() {
		var id int64
		var kind, mode string
		var lane int16
		if err := rows.Scan(&id, &kind, &mode, &lane); err != nil {
			t.Fatal(err)
		}
		if kind != dispatch.KindTopic || mode != dispatch.ModeFull || lane != int16(tkstaskv1.Lane_LANE_P2) {
			t.Errorf("post %d: job %s %s lane %d", id, kind, mode, lane)
		}
		got = append(got, id)
	}
	rows.Close()
	if len(got) != 2 || got[0] != 9001 || got[1] != 9002 {
		t.Fatalf("first round read %v, want [9001 9002]", got)
	}
	if err := s.topics(ctx); err != nil {
		t.Fatal(err)
	}
	_ = e.db.QueryRow(ctx, `SELECT count(*) FROM topic_reads`).Scan(&n)
	if n != 3 {
		t.Fatalf("after two rounds: %d read, want 9002, 9001 and 9006", n)
	}
	if err := s.topics(ctx); err != nil {
		t.Fatal(err)
	}
	_ = e.db.QueryRow(ctx, `SELECT count(*) FROM topic_reads`).Scan(&n)
	if n != 3 {
		t.Fatalf("a post read twice, or a list post or one under min_comments read: %d", n)
	}
}
