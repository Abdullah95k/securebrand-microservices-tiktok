package content

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
)

// foundJobs are the kinds of jobs that read accounts nobody follows, to
// find new ones: entry checks, discovery's pages, and the comments of posts
// those pages showed (internal/tt/dispatch's kinds, repeated as in
// coverage.go).
var foundJobs = []string{"entry", "discover", "topic"}

type record interface{ GetObs() *commonv1.Observation }

// followedOnly leaves out what discovery read of accounts that are not on
// the schedule: tks keeps it to judge them, and nobody else needs it
// (2027-01-02: 213,000 posts of 63,600 such accounts in 90 minutes, each
// into the analysis service's paid queue). They don't reach the change
// gate either, so when such an account is added its first read, a year
// back, sends its posts as new, whatever is stored. Records of any other
// job pass: a check's, a client's on-demand read's, and those of an account
// registered by its name, whose user id the schedule learns only from its
// first read.
func (e *Emitter) followedOnly(ctx context.Context, msgs []proto.Message) ([]proto.Message, error) {
	ids := map[string]bool{}
	for _, m := range msgs {
		if r, ok := m.(record); ok {
			for _, id := range r.GetObs().GetJobIds() {
				if uuid.Validate(id) == nil {
					ids[id] = true
				}
			}
		}
	}
	if len(ids) == 0 {
		return msgs, nil
	}
	found, err := column[string](ctx, e, `SELECT job_id::text FROM jobs WHERE job_id = ANY($1::uuid[]) AND kind = ANY($2)`, keys(ids), foundJobs)
	if err != nil || len(found) == 0 {
		return msgs, err
	}
	fromDiscovery := func(m proto.Message) bool {
		r, ok := m.(record)
		if !ok {
			return false
		}
		for _, id := range r.GetObs().GetJobIds() {
			if found[id] {
				return true
			}
		}
		return false
	}
	users := map[int64]bool{}
	for _, m := range msgs {
		if u := accountOf(m); u != 0 && fromDiscovery(m) {
			users[u] = true
		}
	}
	followed, err := column[int64](ctx, e, `SELECT user_id FROM account_schedule WHERE enabled AND user_id = ANY($1)`, keys(users))
	if err != nil {
		return nil, err
	}
	out := make([]proto.Message, 0, len(msgs))
	sounds := map[int64]bool{} // of posts that go out
	for _, m := range msgs {
		if p, ok := m.(*ttv1.Post); ok && p.MusicId != nil && (!fromDiscovery(m) || followed[p.UserId]) {
			sounds[*p.MusicId] = true
		}
	}
	for _, m := range msgs {
		keep := !fromDiscovery(m)
		if !keep {
			if mu, ok := m.(*ttv1.Music); ok {
				keep = sounds[mu.MusicId]
			} else {
				keep = followed[accountOf(m)]
			}
		}
		if keep {
			out = append(out, m)
			continue
		}
		metrics.ContentHeld.WithLabelValues(string(m.ProtoReflect().Descriptor().Name())).Inc()
	}
	return out, nil
}

// accountOf is the account a record belongs to (0: none, a sound).
func accountOf(m proto.Message) int64 {
	if u, ok := m.(interface{ GetUserId() int64 }); ok {
		return u.GetUserId()
	}
	return 0
}

func keys[K comparable](m map[K]bool) []K {
	out := make([]K, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// column reads a query's one column as a set.
func column[K comparable](ctx context.Context, e *Emitter, q string, args ...any) (map[K]bool, error) {
	rows, err := e.DB.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("content: followed accounts: %w", err)
	}
	defer rows.Close()
	out := map[K]bool{}
	for rows.Next() {
		var k K
		if err := rows.Scan(&k); err != nil {
			return nil, fmt.Errorf("content: followed accounts: %w", err)
		}
		out[k] = true
	}
	return out, rows.Err()
}
