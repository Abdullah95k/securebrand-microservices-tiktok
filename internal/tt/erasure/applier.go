package erasure

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
)

// Content topics an erased account's key is tombstoned on (account-keyed),
// and the media topic its profile pictures' keys are tombstoned on.
var tombstoneTopics = []string{"content.account.v1", "content.account_snapshot.v1", "content.follow.v1"}

const mediaTopic = "content.media.v1"

// Applier is the leader's side of the erasure (tt.erasure.mode): in record
// mode it counts what each recorded request would change, in a
// transaction it rolls back; in apply mode it carries the request out,
// sends the affected records again and tombstones the subject's keys.
//
// An applied request is run a second time Recheck later, which catches
// what the persister wrote while the first pass ran (a batch that looked
// the subject up just before); only then is the subject's id dropped
// from tt.erasures, leaving the keyed hash and the replacement.
type Applier struct {
	DB     *pgxpool.Pool
	Secret []byte
	Mode   string
	// Content sends the contract records again (nil: tt.content off).
	Content *content.Emitter
	Recheck time.Duration
	// Batch is how many requests one tick takes (10).
	Batch int
	Now   func() time.Time
}

func (a *Applier) now() time.Time {
	if a.Now != nil {
		return a.Now().UTC()
	}
	return time.Now().UTC()
}

type pending struct {
	key     []byte
	userID  int64
	entry   Entry
	request string
	applied *time.Time
	counted *time.Time
	counts  Counts
}

// firstDone reports whether the first pass finished: counted at or after
// it was applied.
func (p pending) firstDone() bool {
	return p.applied != nil && p.counted != nil && !p.counted.Before(*p.applied)
}

// Tick handles the pending requests: counted in record mode, carried out
// in apply mode.
func (a *Applier) Tick(ctx context.Context) error {
	var n int64
	if err := a.DB.QueryRow(ctx, `SELECT count(*) FROM erasures WHERE pending_user_id IS NOT NULL`).Scan(&n); err != nil {
		return err
	}
	metrics.ErasurePending.Set(float64(n))
	switch a.Mode {
	case ModeRecord:
		return a.record(ctx)
	case ModeApply:
		return a.apply(ctx)
	}
	return nil
}

func (a *Applier) batch() int {
	if a.Batch > 0 {
		return a.Batch
	}
	return 10
}

func (a *Applier) recheck() time.Duration {
	if a.Recheck > 0 {
		return a.Recheck
	}
	return 10 * time.Minute
}

func (a *Applier) load(ctx context.Context, where string, args ...any) ([]pending, error) {
	rows, err := a.DB.Query(ctx, `SELECT subject_key, pending_user_id, replacement_id, request_id, applied_at, counted_at,
			coalesce(counts, '{}')
		FROM erasures WHERE pending_user_id IS NOT NULL AND (`+where+`) ORDER BY received_at LIMIT `+fmt.Sprint(a.batch()), args...)
	if err != nil {
		return nil, fmt.Errorf("erasure: pending: %w", err)
	}
	defer rows.Close()
	var out []pending
	for rows.Next() {
		var p pending
		var rep string
		var counts []byte
		if err := rows.Scan(&p.key, &p.userID, &rep, &p.request, &p.applied, &p.counted, &counts); err != nil {
			return nil, err
		}
		p.entry = NewEntry(a.Secret, rep)
		p.counts = Counts{}
		_ = json.Unmarshal(counts, &p.counts)
		out = append(out, p)
	}
	return out, rows.Err()
}

func (p pending) subject() Subject { return Subject{UserID: p.userID, Key: p.key, Entry: p.entry} }

// record counts each request not yet counted, changing nothing.
func (a *Applier) record(ctx context.Context) error {
	ps, err := a.load(ctx, `counted_at IS NULL`)
	if err != nil {
		return err
	}
	for _, p := range ps {
		tx, err := a.DB.Begin(ctx)
		if err != nil {
			return err
		}
		ch, err := Plan(ctx, tx, p.subject())
		_ = tx.Rollback(ctx) // record mode changes nothing
		if err != nil {
			metrics.ErasureRequests.WithLabelValues(ModeRecord, "failed").Inc()
			return err
		}
		b, _ := json.Marshal(ch.Counts)
		if _, err := a.DB.Exec(ctx, `UPDATE erasures SET counts = $2, counted_at = $3 WHERE subject_key = $1`,
			p.key, b, a.now()); err != nil {
			return err
		}
		observe(ch.Counts, ModeRecord)
		metrics.ErasureRequests.WithLabelValues(ModeRecord, "done").Inc()
		slog.Info("erasure: counted (record mode, nothing changed)", "request", p.request, "rows", ch.Counts.Total(),
			"by_table", summary(ch.Counts), "posts", len(ch.Posts), "comments", len(ch.Comments), "pictures", len(ch.Avatars))
	}
	return nil
}

// apply carries out each request: a first pass, then the recheck.
func (a *Applier) apply(ctx context.Context) error {
	now := a.now()
	ps, err := a.load(ctx, `applied_at IS NULL OR counted_at IS NULL OR counted_at < applied_at
		OR (rechecked_at IS NULL AND applied_at <= $1)`, now.Add(-a.recheck()))
	if err != nil {
		return err
	}
	for _, p := range ps {
		if err := a.applyOne(ctx, p); err != nil {
			metrics.ErasureRequests.WithLabelValues(ModeApply, "failed").Inc()
			return err
		}
	}
	return nil
}

func (a *Applier) applyOne(ctx context.Context, p pending) error {
	first := !p.firstDone()
	now := a.now()
	if p.applied == nil {
		// From now on the persister and the downloader rewrite the
		// subject's records (they look up applied requests only).
		if _, err := a.DB.Exec(ctx, `UPDATE erasures SET applied_at = $2 WHERE subject_key = $1`, p.key, now); err != nil {
			return err
		}
	}
	content.RegisterErased(p.entry.StandIn, p.entry.ReplacementID)
	var ch *Changes
	err := pgx.BeginFunc(ctx, a.DB, func(tx pgx.Tx) error {
		var err error
		ch, err = Plan(ctx, tx, p.subject())
		return err
	})
	if err != nil {
		return err
	}
	if err := a.republish(ctx, p, ch, now); err != nil {
		return err
	}
	if first {
		p.counts = Counts{} // record mode's counts were a dry run
	}
	for k, v := range ch.Counts {
		p.counts[k] += v
	}
	b, _ := json.Marshal(p.counts)
	result := "done"
	if first {
		_, err = a.DB.Exec(ctx, `UPDATE erasures SET counts = $2, counted_at = $3 WHERE subject_key = $1`, p.key, b, now)
	} else {
		// Done: the subject's own id leaves schema tt.
		result = "recheck"
		_, err = a.DB.Exec(ctx, `UPDATE erasures SET counts = $2, counted_at = $3, rechecked_at = $3, pending_user_id = NULL
			WHERE subject_key = $1`, p.key, b, now)
	}
	if err != nil {
		return err
	}
	observe(ch.Counts, ModeApply)
	metrics.ErasureRequests.WithLabelValues(ModeApply, result).Inc()
	slog.Info("erasure: applied", "pass", result, "request", p.request, "rows", ch.Counts.Total(), "by_table", summary(ch.Counts),
		"posts", len(ch.Posts), "comments", len(ch.Comments), "pictures", len(ch.Avatars))
	return nil
}

// sendBatch is how many records go through the emitter at a time.
const sendBatch = 500

// republish sends the affected posts and comments again (observed now,
// so with a higher version, and the replacement in the subject's place)
// and tombstones the subject's account keys and profile pictures.
func (a *Applier) republish(ctx context.Context, p pending, ch *Changes, now time.Time) error {
	if a.Content == nil {
		return nil
	}
	for i := 0; i < len(ch.Posts); i += sendBatch {
		msgs, err := LoadPosts(ctx, a.DB, ch.Posts[i:min(i+sendBatch, len(ch.Posts))], now)
		if err != nil {
			return err
		}
		if err := a.Content.Emit(ctx, msgs); err != nil {
			return fmt.Errorf("erasure: send posts: %w", err)
		}
	}
	for i := 0; i < len(ch.Comments); i += sendBatch {
		msgs, err := LoadComments(ctx, a.DB, ch.Comments[i:min(i+sendBatch, len(ch.Comments))], now)
		if err != nil {
			return err
		}
		if err := a.Content.Emit(ctx, msgs); err != nil {
			return fmt.Errorf("erasure: send comments: %w", err)
		}
	}
	if ch.Follows > 0 {
		msgs, err := LoadFollows(ctx, a.DB, p.entry.StandIn, now)
		if err != nil {
			return err
		}
		for i := 0; i < len(msgs); i += sendBatch {
			if err := a.Content.Emit(ctx, msgs[i:min(i+sendBatch, len(msgs))]); err != nil {
				return fmt.Errorf("erasure: send follows: %w", err)
			}
		}
	}
	prod := a.Content.Producer
	var recs []*kgo.Record
	for _, t := range tombstoneTopics {
		recs = append(recs, tombstone(prod, t, accountID(p.userID)))
	}
	for _, id := range ch.Avatars {
		recs = append(recs, tombstone(prod, mediaTopic, content.ID("media", id)))
	}
	if err := prod.ProduceSync(ctx, recs...); err != nil {
		return fmt.Errorf("erasure: tombstones: %w", err)
	}
	return nil
}

func tombstone(p content.Producer, topic, key string) *kgo.Record {
	return &kgo.Record{Topic: p.Topic(topic), Key: []byte(key), Value: nil}
}

func observe(c Counts, mode string) {
	for k, v := range c {
		table, action, _ := strings.Cut(k, ".")
		metrics.ErasureRows.WithLabelValues(table, action, mode).Add(float64(v))
	}
}

// summary is the counts as one log field ("accounts.deleted=1 ...").
func summary(c Counts) string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%d", k, c[k])
	}
	return strings.Join(parts, " ")
}
