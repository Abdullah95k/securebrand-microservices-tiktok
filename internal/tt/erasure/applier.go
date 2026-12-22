package erasure

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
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
// from tt.erasures, leaving the keyed hash and the replacement, and is the
// request answered on lifecycle.erasure_outcomes.v1. It waits until the
// sweeper has deleted the subject's pictures, so that the answer is true.
type Applier struct {
	DB     *pgxpool.Pool
	Secret []byte
	Mode   string
	// Content sends the contract records again (nil: tt.content off).
	Content *content.Emitter
	// Producer sends the answers (lifecycle.erasure_outcomes.v1); Options
	// are the contract's checks.
	Producer content.Producer
	Options  conformance.Options
	// Raw is the store of raw answers (nil: none).
	Raw     *RawStore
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
	key      []byte
	received time.Time // guards against a newer record of the same subject
	userID   int64
	entry    Entry
	request  string
	applied  *time.Time
	counted  *time.Time
	counts   Counts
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
			coalesce(counts, '{}'), received_at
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
		if err := rows.Scan(&p.key, &p.userID, &rep, &p.request, &p.applied, &p.counted, &counts, &p.received); err != nil {
			return nil, err
		}
		p.entry = NewEntry(a.Secret, rep)
		p.counts = Counts{}
		_ = json.Unmarshal(counts, &p.counts)
		out = append(out, p)
	}
	return out, rows.Err()
}

func (p pending) subject() Subject {
	return Subject{UserID: p.userID, Key: p.key, Entry: p.entry, Applied: p.applied}
}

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

// apply answers the refused requests, then carries out each request: a
// first pass, then the recheck. One that fails is tried again at the next
// tick and holds up no other.
func (a *Applier) apply(ctx context.Context) error {
	errs := []error{a.refusals(ctx)}
	ps, err := a.load(ctx, `applied_at IS NULL OR counted_at IS NULL OR counted_at < applied_at
		OR (rechecked_at IS NULL AND applied_at <= $1)`, a.now().Add(-a.recheck()))
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	fail := func(err error) {
		metrics.ErasureRequests.WithLabelValues(ModeApply, "failed").Inc()
		errs = append(errs, err)
	}
	var first, second []*passed
	for _, p := range ps {
		d, err := a.pass(ctx, p)
		switch {
		case err != nil:
			fail(err)
		case d == nil:
			metrics.ErasureRequests.WithLabelValues(ModeApply, "waiting").Inc() // for the sweeper
		case d.first:
			first = append(first, d)
		default:
			second = append(second, d)
		}
	}
	// One read of the raw answers for all: every object the first time,
	// then those written since.
	for _, group := range [][]*passed{first, second} {
		if len(group) == 0 {
			continue
		}
		var since time.Time
		for _, d := range group {
			if at := d.p.applied; !d.first && (since.IsZero() || at.Before(since)) {
				since = *at
			}
		}
		if !since.IsZero() {
			since = since.Add(-time.Hour) // the store's clock
		}
		err := a.Raw.Clean(ctx, group, since)
		for _, d := range group {
			if d.rawRewritten+d.rawDeleted > 0 {
				d.ch.Counts.add("raw_answers", "replaced", d.rawRewritten)
				d.ch.Counts.add("raw_answers", "deleted", d.rawDeleted)
				if _, e := a.DB.Exec(ctx, `UPDATE erasures SET held = true WHERE subject_key = $1`, d.p.key); e != nil {
					err = errors.Join(err, e)
				}
			}
		}
		if err != nil {
			fail(err)
			continue
		}
		for _, d := range group {
			if err := a.finish(ctx, d); err != nil {
				fail(err)
			}
		}
	}
	return errors.Join(errs...)
}

// passed is a request whose rows are changed and sent again.
type passed struct {
	p     pending
	ch    *Changes
	first bool
	// names are the secUids, handles and nicknames held of the subject so
	// far (sec:, u:, nick:).
	names []string
	// The saved answers rewritten without the subject, and those deleted.
	rawRewritten, rawDeleted int64
}

// pass changes the subject's rows and sends them again. nil: a recheck
// that waits for the sweeper to delete the subject's files.
func (a *Applier) pass(ctx context.Context, p pending) (*passed, error) {
	d := &passed{p: p, first: !p.firstDone()}
	now := a.now()
	if p.applied == nil {
		// From now on the persister and the downloader rewrite the
		// subject's records (they look up applied requests only).
		if _, err := a.DB.Exec(ctx, `UPDATE erasures SET applied_at = $2 WHERE subject_key = $1`, p.key, now); err != nil {
			return nil, err
		}
	}
	content.RegisterErased(p.entry.StandIn, p.entry.ReplacementID)
	err := pgx.BeginFunc(ctx, a.DB, func(tx pgx.Tx) error {
		var err error
		if d.ch, err = Plan(ctx, tx, p.subject()); err != nil {
			return err
		}
		// Kept with the change itself: a pass that fails after this finds
		// nothing left to change the next time.
		if err := a.rememberNames(ctx, tx, d.ch.Refs, p.entry.StandIn); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `UPDATE erasures SET held = held OR $2,
				pending_names = ARRAY(SELECT DISTINCT unnest(coalesce(pending_names, '{}') || $3::text[]))
			WHERE subject_key = $1 RETURNING pending_names`, p.key, d.ch.Counts.Total() > 0, d.ch.Refs).Scan(&d.names)
	})
	if err != nil {
		return nil, err
	}
	if err := a.republish(ctx, p, d.ch, now); err != nil {
		return nil, err
	}
	if !d.first {
		var files int
		if err := a.DB.QueryRow(ctx, `SELECT count(*) FROM media WHERE status IN ('stored', 'ready') AND (kind = 'avatar' AND author_key = $1
			OR kind = 'music_cover' AND music_id IN (SELECT c.music_id FROM cleared_sounds c JOIN music m ON m.music_id = c.music_id
				WHERE c.stand_in_user_id = $2 AND m.original IS NOT FALSE))`,
			p.entry.StandInKey, p.entry.StandIn).Scan(&files); err != nil {
			return nil, err
		}
		if files > 0 {
			return nil, nil
		}
	}
	return d, nil
}

// finish counts a pass; after the recheck it answers the request and
// drops the subject's id. A newer record of the subject that came
// meanwhile starts over instead.
func (a *Applier) finish(ctx context.Context, d *passed) error {
	p, now := d.p, a.now()
	if d.first {
		p.counts = Counts{} // record mode's counts were a dry run
	}
	for k, v := range d.ch.Counts {
		p.counts[k] += v
	}
	b, _ := json.Marshal(p.counts)
	result := "done"
	if d.first {
		if _, err := a.DB.Exec(ctx, `UPDATE erasures SET counts = $2, counted_at = $3
			WHERE subject_key = $1 AND received_at = $4`, p.key, b, now, p.received); err != nil {
			return err
		}
	} else {
		result = "recheck"
		var held bool
		if err := a.DB.QueryRow(ctx, `SELECT held FROM erasures WHERE subject_key = $1`, p.key).Scan(&held); err != nil {
			return err
		}
		res := lifecyclev1.ErasureResult_ERASURE_RESULT_NOTHING_HELD
		if held {
			res = lifecyclev1.ErasureResult_ERASURE_RESULT_DONE
		}
		if err := a.answer(ctx, newOutcome(p.request, res, lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_UNSPECIFIED, now)); err != nil {
			return err
		}
		// Done: the subject's own id leaves schema tt.
		if _, err := a.DB.Exec(ctx, `UPDATE erasures SET counts = $2, counted_at = $3, rechecked_at = $3, pending_user_id = NULL, pending_names = NULL
			WHERE subject_key = $1 AND received_at = $4`, p.key, b, now, p.received); err != nil {
			return err
		}
	}
	observe(d.ch.Counts, ModeApply)
	metrics.ErasureRequests.WithLabelValues(ModeApply, result).Inc()
	slog.Info("erasure: applied", "pass", result, "request", p.request, "rows", d.ch.Counts.Total(), "by_table", summary(d.ch.Counts),
		"posts", len(d.ch.Posts), "comments", len(d.ch.Comments), "sounds", len(d.ch.Sounds), "pictures", len(d.ch.Avatars))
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
	sounds, err := LoadSounds(ctx, a.DB, ch.Sounds, now)
	if err != nil {
		return err
	}
	if err := a.Content.Emit(ctx, sounds); err != nil {
		return fmt.Errorf("erasure: send sounds: %w", err)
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
