package media

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/topics"
)

// Sweeper deletes the files tks handed over (owner, 2026-11-10: tks
// deletes its own files, replacing D5): a ready file once every required
// consumer has acknowledged it (processed, failed for good, or skipped by
// the consumer's policy), else when its delete_after passes (stored plus
// tt.content.media.delete_after, 72 h). Each deletion removes the object,
// goes out on tt.media.deleted.v1 and, with the contract on (Contract),
// content.media.deleted.v1, and marks the row deleted: the ledger and the
// API then know it is gone, and the file is never downloaded again.
type Sweeper struct {
	DB       *pgxpool.Pool
	S3       *minio.Client
	Producer *kafka.Producer
	// Bucket and Prefix bound what the sweeper deletes: only objects in
	// Bucket whose key starts with Prefix (s3.media_bucket and
	// s3.media_prefix, "tks/" in production). The media bucket is shared
	// with the other platforms' services (igs/, yts/, ...), and tks's key
	// may delete anywhere in it, so a row naming any other object is left
	// alone, never deleted.
	Bucket string
	Prefix string
	// RequiredConsumers must all acknowledge a file before it goes early;
	// DeleteAfter is the deadline after its stored time.
	RequiredConsumers []string
	DeleteAfter       time.Duration
	// Contract sends content.media.deleted.v1 too; Options are its checks.
	Contract bool
	Options  conformance.Options
	// Batch is how many files one transaction deletes (default 1000, as
	// many as one delete request takes); Workers how many such batches run
	// side by side (default 1). Each holds a database connection.
	Batch   int
	Workers int
	Now     func() time.Time

	// ackedSeen is how far the acknowledgements have been read; ackedFull
	// when they were last read from the start.
	ackedSeen, ackedFull time.Time
}

func (s *Sweeper) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

// owns reports whether an object is tks's to delete: in its bucket, under
// its prefix.
func (s *Sweeper) owns(bucket, key string) bool {
	return bucket == s.Bucket && key != "" && strings.HasPrefix(key, s.Prefix)
}

// done are the acknowledgements that end a consumer's interest in a file.
var done = []string{"processed", "failed_permanent", "skipped"}

// maxBatch is how many objects one delete request takes.
const maxBatch = 1000

// Sweep deletes every due file, a batch per transaction, and returns how
// many it deleted: first those past their deadline, by Workers side by side,
// then those every required consumer acknowledged. Due rows are claimed with
// SKIP LOCKED, so several downloader pods sweep side by side without
// deleting a file twice. One Sweep runs at a time in a process.
func (s *Sweeper) Sweep(ctx context.Context) (int, error) {
	if len(s.RequiredConsumers) == 0 || s.DeleteAfter <= 0 {
		return 0, fmt.Errorf("media sweeper: required consumers and delete_after must be set")
	}
	if s.Bucket == "" {
		return 0, fmt.Errorf("media sweeper: the media bucket must be set")
	}
	batch := s.Batch
	if batch <= 0 || batch > maxBatch {
		batch = maxBatch
	}
	var total atomic.Int64
	stop := s.progress(ctx, &total)
	defer stop()
	g, gctx := errgroup.WithContext(ctx)
	for range max(1, s.Workers) {
		g.Go(func() error { return s.expired(gctx, batch, &total) })
	}
	// An object the store will not delete must not hold back the others.
	err := g.Wait()
	if ctx.Err() == nil {
		err = errors.Join(err, s.acked(ctx, batch, &total))
	}
	return int(total.Load()), err
}

// progress logs every minute what a long sweep has deleted so far.
func (s *Sweeper) progress(ctx context.Context, total *atomic.Int64) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				slog.Info("media sweeper: still deleting", "deleted", total.Load())
			}
		}
	}()
	return cancel
}

type dueFile struct {
	id, bucket, key, kind string
	size                  int64
	acked                 bool
	// at is the file's deadline: the next batch goes on from it.
	at *time.Time
}

// columns a claim reads of media m. $1 the required consumers, $2 done, $3
// the bucket, $4 the prefix.
const (
	dueColumns = `m.media_id::text, coalesce(m.s3_bucket, ''), coalesce(m.s3_key, ''), m.kind, coalesce(m.size_bytes, 0)`
	allAcked   = `NOT EXISTS (SELECT 1 FROM unnest($1::text[]) AS c(consumer) WHERE NOT EXISTS (
		SELECT 1 FROM media_acks a WHERE a.media_id = m.media_id AND a.consumer = c.consumer AND a.status = ANY($2)))`
	owned = `m.status = 'ready' AND m.s3_bucket = $3 AND left(m.s3_key, length($4)) = $4`
)

// expired deletes the files past their deadline, the longest due first, by
// media_ready_idx (delete_after of ready files): each batch goes on from the
// last one's deadline, so it never reads the files not due yet, nor again
// those already deleted.
func (s *Sweeper) expired(ctx context.Context, batch int, total *atomic.Int64) error {
	now := s.now()
	from := time.Time{}
	for {
		files, err := s.sweepBatch(ctx, now, total, `SELECT `+dueColumns+`, `+allAcked+`, m.delete_after FROM media m
			WHERE `+owned+` AND m.delete_after <= $5 AND m.delete_after >= $6
			ORDER BY m.delete_after LIMIT $7 FOR UPDATE OF m SKIP LOCKED`, now, from, batch)
		if err != nil {
			return err
		}
		if len(files) < batch {
			break
		}
		from = *files[len(files)-1].at
	}
	// Files stored without a deadline of their own (none since M20).
	for {
		files, err := s.sweepBatch(ctx, now, total, `SELECT `+dueColumns+`, `+allAcked+`, m.delete_after FROM media m
			WHERE `+owned+` AND m.delete_after IS NULL AND m.stored_at + $5::interval <= $6
			ORDER BY m.stored_at LIMIT $7 FOR UPDATE OF m SKIP LOCKED`, s.DeleteAfter, now, batch)
		if err != nil || len(files) < batch {
			return err
		}
	}
}

const (
	// ackLag is how late an acknowledgement may be recorded after the time
	// it names; later ones are found by the next read from the start, or
	// by the deadline.
	ackLag = 15 * time.Minute
	// ackFullEvery is how often the acknowledgements are read from the
	// start.
	ackFullEvery = 6 * time.Hour
)

// acked deletes the files every required consumer is done with, by
// media_acks_time_idx: a file becomes due with its last acknowledgement, so
// only those recorded since the last sweep are read. None older than
// DeleteAfter matters: its file was stored before it and is past its
// deadline.
func (s *Sweeper) acked(ctx context.Context, batch int, total *atomic.Int64) error {
	now := s.now()
	start := now.Add(-s.DeleteAfter)
	full := now.Sub(s.ackedFull) >= ackFullEvery
	if !full && s.ackedSeen.After(start) {
		start = s.ackedSeen
	}
	// A page of acknowledgements by their time, then their files by id:
	// joined in one query, the planner read all of both tables a batch.
	after := uuid.Nil.String()
	var failed error
	failures := 0
	for {
		rows, err := s.DB.Query(ctx, `SELECT media_id::text, acked_at FROM media_acks
			WHERE (acked_at, media_id) > ($1, $2::uuid) AND consumer = ANY($3) AND status = ANY($4)
			ORDER BY acked_at, media_id LIMIT $5`, start, after, s.RequiredConsumers, done, batch)
		if err != nil {
			return err
		}
		var ids []string
		var id string
		var at time.Time
		if _, err := pgx.ForEachRow(rows, []any{&id, &at}, func() error { ids = append(ids, id); return nil }); err != nil {
			return err
		}
		if len(ids) > 0 {
			if _, err := s.sweepBatch(ctx, now, total, `SELECT `+dueColumns+`, true, m.delete_after FROM media m
				WHERE m.media_id = ANY($5::uuid[]) AND `+owned+` AND `+allAcked+` FOR UPDATE OF m SKIP LOCKED`, ids); err != nil {
				failed = err
				if failures++; failures >= 3 {
					return err // not one object: the store or the database
				}
			} else {
				failures = 0
			}
		}
		if len(ids) < batch {
			break
		}
		start, after = at, id
	}
	if failed != nil {
		return failed // read again from the same point by the next sweep
	}
	s.ackedSeen = now.Add(-ackLag)
	if full {
		s.ackedFull = now
	}
	return nil
}

// sweepBatch claims the files q selects and deletes them: their objects,
// then the events, then the rows, in one transaction. A file whose object
// the store did not delete stays ready for the next sweep. It returns the
// files claimed.
func (s *Sweeper) sweepBatch(ctx context.Context, now time.Time, total *atomic.Int64, q string, args ...any) ([]dueFile, error) {
	var claimed []dueFile
	n := 0
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, q, append([]any{s.RequiredConsumers, done, s.Bucket, s.Prefix}, args...)...)
		if err != nil {
			return err
		}
		claimed, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (dueFile, error) {
			var f dueFile
			return f, r.Scan(&f.id, &f.bucket, &f.key, &f.kind, &f.size, &f.acked, &f.at)
		})
		if err != nil || len(claimed) == 0 {
			return err
		}
		for _, f := range claimed {
			if !s.owns(f.bucket, f.key) {
				// The query selects none; checked again before any delete.
				return fmt.Errorf("media sweeper: %s names %s/%s, outside %s/%s*", f.id, f.bucket, f.key, s.Bucket, s.Prefix)
			}
		}
		files, err := s.remove(ctx, claimed)
		if err != nil {
			return err
		}
		b := s.Producer.NewBatch()
		ids := make([]string, 0, len(files))
		for _, f := range files {
			reason := commonv1.DeleteReason_DELETE_REASON_TTL_EXPIRED
			if f.acked {
				reason = commonv1.DeleteReason_DELETE_REASON_ACKED
			}
			ev := &commonv1.MediaDeleted{EventId: f.id + ":deleted", MediaId: f.id, Reason: reason, DeletedAt: timestamppb.New(now),
				Platform: commonv1.Platform_PLATFORM_TIKTOK,
				Object:   &commonv1.S3Object{Bucket: f.bucket, Key: f.key, Size: f.size}}
			if err := b.AddProto(ctx, topics.MediaDeleted, f.id, ev); err != nil {
				return err
			}
			if s.Contract {
				m := content.MediaDeleted(f.id, f.acked, now)
				if err := content.Check(m, s.Options); err != nil {
					metrics.ContentEvents.WithLabelValues(content.TopicMediaDeleted, "invalid").Inc()
					slog.Warn("media sweeper: deleted event breaks the contract, not sent", "media", f.id, "err", err)
				} else {
					rec, err := content.Record(s.Producer, content.TopicMediaDeleted, m.MediaId, m)
					if err != nil {
						return err
					}
					b.Add(ctx, rec)
					metrics.ContentEvents.WithLabelValues(content.TopicMediaDeleted, "sent").Inc()
				}
			}
			ids = append(ids, f.id)
		}
		if err := b.Wait(ctx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE media SET status = 'deleted', deleted_at = $2 WHERE media_id = ANY($1::uuid[])`, ids, now); err != nil {
			return err
		}
		for _, f := range files {
			reason := "expired"
			if f.acked {
				reason = "acked"
			}
			metrics.MediaDeleted.WithLabelValues(reason).Inc()
		}
		n = len(files)
		return nil
	})
	if err != nil {
		return nil, err
	}
	total.Add(int64(n))
	return claimed, nil
}

// removeAlone is how many objects are deleted side by side, one a request,
// when the store did not confirm them in the batch's.
const removeAlone = 16

// remove deletes the files' objects with one request and returns the files
// whose objects are gone (one already gone counts). What that request did
// not confirm, or a store that does not know it, is deleted one by one. It
// fails only when nothing could be deleted.
func (s *Sweeper) remove(ctx context.Context, files []dueFile) ([]dueFile, error) {
	objects := make(chan minio.ObjectInfo, len(files))
	for _, f := range files {
		objects <- minio.ObjectInfo{Key: f.key}
	}
	close(objects)
	gone := map[string]bool{}
	var lastErr error
	for r := range s.S3.RemoveObjectsWithResult(ctx, s.Bucket, objects, minio.RemoveObjectsOptions{}) {
		if r.Err != nil {
			lastErr = r.Err
			continue
		}
		gone[r.ObjectName] = true
	}
	var left []dueFile
	for _, f := range files {
		if !gone[f.key] {
			left = append(left, f)
		}
	}
	if ctx.Err() == nil {
		var mu sync.Mutex
		var g errgroup.Group
		g.SetLimit(removeAlone)
		for _, f := range left {
			g.Go(func() error {
				err := s.S3.RemoveObject(ctx, f.bucket, f.key, minio.RemoveObjectOptions{})
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					lastErr = err
				} else {
					gone[f.key] = true
				}
				return nil
			})
		}
		_ = g.Wait()
	}
	out := make([]dueFile, 0, len(files))
	for _, f := range files {
		if gone[f.key] {
			out = append(out, f)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("media sweeper: remove %d objects: %w", len(files), cmp.Or(lastErr, ctx.Err()))
	}
	if kept := len(files) - len(out); kept > 0 {
		slog.Warn("media sweeper: objects not deleted, tried again by the next sweep", "objects", kept, "err", lastErr)
	}
	return out, nil
}

// Backlog publishes how many files are past their deadline and still
// stored, and how long the longest due has been.
func (s *Sweeper) Backlog(ctx context.Context) error {
	var n int64
	var oldest *time.Time
	now := s.now()
	if err := s.DB.QueryRow(ctx, `SELECT count(*), min(delete_after) FROM media WHERE status = 'ready' AND delete_after <= $1`, now).
		Scan(&n, &oldest); err != nil {
		return err
	}
	age := 0.0
	if oldest != nil {
		age = now.Sub(*oldest).Seconds()
	}
	metrics.MediaDue.Set(float64(n))
	metrics.MediaDueOldest.Set(age)
	return nil
}

// RunBacklog publishes the backlog every interval until ctx ends, apart
// from Run: a long sweep must not hide it.
func (s *Sweeper) RunBacklog(ctx context.Context, every time.Duration) error {
	t := time.NewTicker(max(every, time.Minute))
	defer t.Stop()
	for {
		if err := s.Backlog(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("media sweeper: backlog", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Run sweeps every interval until ctx ends; a failed sweep is logged and
// tried again at the next tick.
func (s *Sweeper) Run(ctx context.Context, every time.Duration) error {
	if every <= 0 {
		every = 5 * time.Minute
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		n, err := s.Sweep(ctx)
		switch {
		case err != nil && ctx.Err() == nil:
			slog.Warn("media sweeper: sweep failed", "deleted", n, "err", err)
		case n > 0:
			slog.Info("media sweeper: files deleted", "deleted", n)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}
