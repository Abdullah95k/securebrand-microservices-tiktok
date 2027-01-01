package media

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	mediav1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/media/v1"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/topics"
)

// The sweeper (owner, 2026-11-10: tks deletes its own files) deletes a
// ready file once every required consumer acknowledged it (processed,
// failed for good, or skipped), or at its deadline; not one a consumer has
// yet to acknowledge, nor one whose retryable failure is pending, before
// the deadline. Each deletion removes the object, goes out on tks's topic
// and the contract's, and marks the row deleted; a second sweep deletes
// nothing more. An object outside tks's prefix in the shared bucket is
// never deleted, however due its row.
func TestSweeper(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	ids := map[string]string{
		"acked":    "11111111-1111-5111-8111-000000000001", // both consumers processed
		"partly":   "11111111-1111-5111-8111-000000000002", // one of two
		"expired":  "11111111-1111-5111-8111-000000000003", // past its deadline, no ack
		"retrying": "11111111-1111-5111-8111-000000000004", // a retryable failure, not yet due
		"stored":   "11111111-1111-5111-8111-000000000005", // not handed over yet
		"failed":   "11111111-1111-5111-8111-000000000006", // processed and failed for good
		"foreign":  "11111111-1111-5111-8111-000000000007", // acked and past due, but outside tks/
	}
	for name, id := range ids {
		st, stored := "ready", now.Add(-time.Hour)
		var deleteAfter *time.Time
		switch name {
		case "stored":
			st = "stored"
		case "expired":
			d := now.Add(-time.Minute)
			deleteAfter = &d
		}
		key := "tks/media/" + id
		if name == "foreign" {
			// Another platform's object in the shared bucket.
			key = "igs/media/" + id
			d := now.Add(-time.Minute)
			deleteAfter = &d
		}
		if _, err := e.s3.PutObject(ctx, "tks-media", key, bytes.NewReader([]byte("x")), 1, minio.PutObjectOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.db.Exec(ctx, `INSERT INTO media (media_id, source_media_id, kind, variant, user_id, post_id, status, s3_bucket, s3_key,
			size_bytes, stored_at, delete_after) VALUES ($1::uuid, $1::text, 'cover', 'original', 7, 8, $2, 'tks-media', $3, 1, $4, $5)`,
			id, st, key, stored, deleteAfter); err != nil {
			t.Fatal(err)
		}
	}
	ack := func(id, consumer, status string) {
		if _, err := e.db.Exec(ctx, `INSERT INTO media_acks (media_id, consumer, status, acked_at) VALUES ($1, $2, $3, $4)`,
			id, consumer, status, now); err != nil {
			t.Fatal(err)
		}
	}
	ack(ids["acked"], "sb-analysis", "processed")
	ack(ids["acked"], "other", "skipped")
	ack(ids["partly"], "sb-analysis", "processed")
	ack(ids["retrying"], "sb-analysis", "failed_retryable")
	ack(ids["retrying"], "other", "processed")
	ack(ids["failed"], "sb-analysis", "failed_permanent")
	ack(ids["failed"], "other", "processed")
	ack(ids["foreign"], "sb-analysis", "processed")
	ack(ids["foreign"], "other", "processed")

	s := &Sweeper{DB: e.db, S3: e.s3, Producer: e.prod, Bucket: "tks-media", Prefix: "tks/",
		RequiredConsumers: []string{"sb-analysis", "other"}, DeleteAfter: 72 * time.Hour,
		Contract: true, Batch: 2, Now: func() time.Time { return now }}
	n, err := s.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("%d files deleted, want 3 (acked, expired, failed)", n)
	}
	gone := map[string]bool{"acked": true, "expired": true, "failed": true}
	for name, id := range ids {
		st, _ := status(t, e.db, id)
		key := "tks/media/" + id
		if name == "foreign" {
			key = "igs/media/" + id
		}
		_, err := e.s3.StatObject(ctx, "tks-media", key, minio.StatObjectOptions{})
		if gone[name] != (st == "deleted") || gone[name] != (err != nil) {
			t.Errorf("%s: status %q, object err %v", name, st, err)
		}
	}
	// The events: tks's and the contract's, with the reason.
	reasons := map[string]string{}
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.brokers...), kgo.ConsumeTopics(e.prefix+topics.MediaDeleted, e.prefix+content.TopicMediaDeleted),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for len(reasons) < 6 && pctx.Err() == nil {
		cl.PollFetches(pctx).EachRecord(func(r *kgo.Record) {
			if r.Topic == e.prefix+topics.MediaDeleted {
				var ev commonv1.MediaDeleted
				if err := proto.Unmarshal(r.Value, &ev); err == nil {
					reasons["tks:"+ev.MediaId] = ev.Reason.String()
				}
				return
			}
			var ev mediav1.MediaDeleted
			if err := proto.Unmarshal(r.Value, &ev); err == nil {
				reasons["contract:"+content.MediaID(ev.MediaId)] = ev.Reason.String()
			}
		})
	}
	want := map[string]string{
		"tks:" + ids["acked"]: "DELETE_REASON_ACKED", "tks:" + ids["failed"]: "DELETE_REASON_ACKED", "tks:" + ids["expired"]: "DELETE_REASON_TTL_EXPIRED",
		"contract:" + ids["acked"]: "DELETE_REASON_PROCESSED", "contract:" + ids["failed"]: "DELETE_REASON_PROCESSED",
		"contract:" + ids["expired"]: "DELETE_REASON_EXPIRED",
	}
	for k, v := range want {
		if reasons[k] != v {
			t.Errorf("%s: reason %q, want %q (all %v)", k, reasons[k], v, reasons)
		}
	}
	if n, err := s.Sweep(ctx); err != nil || n != 0 {
		t.Fatalf("second sweep: %d deleted, %v", n, err)
	}
	// The ledger's own handling of the deletion is idempotent: the row stays
	// deleted.
	if err := (&Ledger{DB: e.db}).deleted(ctx, deletion{mediaID: ids["acked"], reason: "acked"}); err != nil {
		t.Fatal(err)
	}
	if st, _ := status(t, e.db, ids["acked"]); st != "deleted" {
		t.Fatalf("acked file %q after the ledger", st)
	}
}

// A backlog of more than two full requests, by two workers: every due file
// goes once, none that is not due; the backlog figure follows. A store that
// does not know the batch request, or refuses some of it, has its objects
// deleted one by one; what it does not delete stays for the next sweep.
func TestSweeperBacklog(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	id := func(i int) string { return fmt.Sprintf("22222222-2222-5222-8222-%012d", i) }
	put := func(from, to int, due time.Duration) {
		t.Helper()
		g := errgroup.Group{}
		g.SetLimit(32)
		for i := from; i < to; i++ {
			g.Go(func() error {
				_, err := e.s3.PutObject(ctx, "tks-media", "tks/media/"+id(i), bytes.NewReader([]byte("x")), 1, minio.PutObjectOptions{})
				return err
			})
		}
		if err := g.Wait(); err != nil {
			t.Fatal(err)
		}
		if _, err := e.db.Exec(ctx, `INSERT INTO media (media_id, source_media_id, kind, variant, status, s3_bucket, s3_key, size_bytes, stored_at, delete_after)
			SELECT x::uuid, x, 'avatar', 'original', 'ready', 'tks-media', 'tks/media/' || x, 1, $4::timestamptz - interval '72 hours', $4::timestamptz - (i % 7) * interval '1 second'
			FROM generate_series($1::int, $2::int - 1) i, LATERAL (SELECT $3::text || lpad(i::text, 12, '0')) AS v(x)`,
			from, to, "22222222-2222-5222-8222-", now.Add(-due)); err != nil {
			t.Fatal(err)
		}
	}
	count := func(q string) (n int) {
		t.Helper()
		if err := e.db.QueryRow(ctx, `SELECT count(*) FROM media WHERE `+q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	objects := func() (n int) {
		for o := range e.s3.ListObjects(ctx, "tks-media", minio.ListObjectsOptions{Recursive: true}) {
			if o.Err != nil {
				t.Fatal(o.Err)
			}
			n++
		}
		return n
	}
	gauge := func(g prometheus.Gauge) float64 {
		var m dto.Metric
		if err := g.Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetGauge().GetValue()
	}
	put(0, 2300, 3*time.Hour)
	put(2300, 2400, -time.Hour) // not due yet
	s := &Sweeper{DB: e.db, S3: e.s3, Producer: e.prod, Bucket: "tks-media", Prefix: "tks/", RequiredConsumers: []string{"sb-analysis"},
		DeleteAfter: 72 * time.Hour, Workers: 2, Now: func() time.Time { return now }}
	if err := s.Backlog(ctx); err != nil {
		t.Fatal(err)
	}
	if n, age := gauge(metrics.MediaDue), gauge(metrics.MediaDueOldest); n != 2300 || age < 3*3600 || age > 3*3600+10 {
		t.Errorf("backlog %v files, oldest %v s, want 2300 and 3 h", n, age)
	}
	if n, err := s.Sweep(ctx); err != nil || n != 2300 {
		t.Fatalf("%d deleted, %v, want 2300", n, err)
	}
	if d, r, o := count(`status = 'deleted'`), count(`status = 'ready'`), objects(); d != 2300 || r != 100 || o != 100 {
		t.Fatalf("%d rows deleted, %d ready, %d objects: want 2300, 100 and 100", d, r, o)
	}
	if err := s.Backlog(ctx); err != nil || gauge(metrics.MediaDue) != 0 || gauge(metrics.MediaDueOldest) != 0 {
		t.Errorf("backlog after the sweep: %v, %v files", err, gauge(metrics.MediaDue))
	}

	// An acknowledgement after the sweep is found by the next one.
	if _, err := e.db.Exec(ctx, `INSERT INTO media_acks (media_id, consumer, status, acked_at) VALUES ($1, 'sb-analysis', 'skipped', $2)`, id(2300), now); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("acknowledged since: %d deleted, %v, want 1", n, err)
	}

	// The store refuses batch requests, and one object altogether.
	stuck := "/tks-media/tks/media/" + id(3000)
	var batches atomic.Int64
	u := e.s3.EndpointURL()
	rp := httputil.NewSingleHostReverseProxy(u)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
			batches.Add(1)
			w.WriteHeader(http.StatusNotImplemented)
		case r.Method == http.MethodDelete && r.URL.Path == stuck:
			w.WriteHeader(http.StatusForbidden)
		default:
			rp.ServeHTTP(w, r)
		}
	}))
	defer srv.Close()
	pu, _ := url.Parse(srv.URL)
	refusing, err := minio.New(pu.Host, &minio.Options{Creds: credentials.NewStaticV4("k", "secretsecret", ""), Region: "us-east-1", MaxRetries: 1})
	if err != nil {
		t.Fatal(err)
	}
	put(3000, 3040, time.Hour)
	s.S3 = refusing
	if n, err := s.Sweep(ctx); err != nil || n != 39 || batches.Load() == 0 {
		t.Fatalf("one by one: %d deleted, %v, %d batch requests, want 39", n, err, batches.Load())
	}
	if st, _ := status(t, e.db, id(3000)); st != "ready" {
		t.Fatalf("the object the store kept: row %q, want ready", st)
	}
	if _, err := e.db.Exec(ctx, `INSERT INTO media_acks (media_id, consumer, status, acked_at) VALUES ($1, 'sb-analysis', 'processed', $2)`, id(2301), now); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Sweep(ctx); err == nil || n != 1 {
		t.Fatalf("only the refused one due, another acknowledged: %d, %v, want that one and an error", n, err)
	}
	s.S3 = e.s3
	if n, err := s.Sweep(ctx); err != nil || n != 1 {
		t.Fatalf("the store works again: %d, %v", n, err)
	}
}
