package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/dispatch"
)

// SourceTopic switches the topic reads (tt.discovery.sources.topic).
const SourceTopic = "topic"

// topicPost is a topic post due its read.
type topicPost struct {
	postID, userID int64
	created        time.Time
	username       string
	photo          bool
	comments       int64
}

// topics is the topic reads' round (owner D-027: frequent commenters on
// tracked topics): the posts discovery found by keyword search or hashtag,
// with enough comments and not read yet, the most commented first (only
// those whose author's username is stored: a post page needs it), each
// sent once to have its comments and replies read (a topic job, lane p2,
// which the budget pauses), up to the batch and the reads running
// fleet-wide. Their commenters are then found as commenters on monitored
// posts are (persist.topicPost).
func (s *Discovery) topics(ctx context.Context) error {
	cfg := s.D.Cfg.TT.Discovery
	if !cfg.SourceOn(SourceTopic) {
		return nil
	}
	tc := cfg.Topics
	var running int
	if err := s.D.DB.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE kind = $1 AND status IN ('running', 'finalizing')`,
		dispatch.KindTopic).Scan(&running); err != nil {
		return err
	}
	n := tc.Batch
	if tc.MaxRunning > 0 {
		n = min(n, tc.MaxRunning-running)
	}
	if n <= 0 {
		return nil
	}
	rows, err := s.D.DB.Query(ctx, `SELECT p.post_id, p.user_id, p.created_at, coalesce(a.username, ''), p.kind = 'photo',
			coalesce(p.comment_count, 0)
		FROM posts p JOIN accounts a ON a.user_id = p.user_id AND a.username IS NOT NULL
		WHERE p.discovered_via IN ('search', 'hashtag') AND coalesce(p.comment_count, 0) >= $1 AND p.status = 'visible'
		  AND NOT EXISTS (SELECT 1 FROM topic_reads t WHERE t.post_id = p.post_id)
		ORDER BY p.comment_count DESC NULLS LAST, p.post_id LIMIT $2`, max(tc.MinComments, 1), n)
	if err != nil {
		return err
	}
	due, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (topicPost, error) {
		var t topicPost
		return t, r.Scan(&t.postID, &t.userID, &t.created, &t.username, &t.photo, &t.comments)
	})
	if err != nil {
		return err
	}
	for _, t := range due {
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		tag, err := s.D.DB.Exec(ctx, `INSERT INTO topic_reads (post_id, user_id, job_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
			t.postID, t.userID, id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			continue
		}
		client := s.client
		scope := &tkstaskv1.PostScope{PostId: t.postID, UserId: t.userID, CreatedAt: timestamppb.New(t.created),
			CommentCountSeen: t.comments, Username: t.username, Photo: t.photo}
		if _, _, err := s.Dispatch.Create(ctx, dispatch.Request{ClientID: &client, Kind: dispatch.KindTopic, JobID: id,
			Lane: tkstaskv1.Lane_LANE_P2, Post: scope}, 0); err != nil {
			slog.Warn("discovery: topic read not started", "post", t.postID, "err", err)
			if _, err := s.D.DB.Exec(ctx, `DELETE FROM topic_reads WHERE post_id = $1 AND job_id = $2`, t.postID, id); err != nil {
				return err
			}
		}
	}
	return nil
}
