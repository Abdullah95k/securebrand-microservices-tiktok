package erasure

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
)

// RawStore is where the crawlers keep raw answers (internal/crawl/rawsink):
// failures and a sample of the good ones, for good, as compressed JSON
// lines. An answer that names an erased account, by id, secUid or handle,
// is rewritten in place (target.cut): the person goes, everything else stays.
// One that can't be cleaned is deleted, and the object with it when nothing
// is left.
type RawStore struct {
	S3     *minio.Client
	Bucket string
	// Prefixes are tks's own key prefixes in the bucket, which it shares
	// with the other collectors; nothing outside them is read or touched.
	Prefixes []string
	// Workers read objects side by side (16).
	Workers int
}

// rawBudget bounds the compressed bytes read at one time: a full object is
// some 8 MB unpacked, and the leader has little memory.
const rawBudget = 2 << 20

// Clean cleans the answers naming any of the subjects in the objects
// changed since a time (zero: all), and counts each subject's.
func (r *RawStore) Clean(ctx context.Context, ds []*passed, since time.Time) error {
	if r == nil || len(ds) == 0 {
		return nil
	}
	if slices.Contains(r.Prefixes, "") {
		return errors.New("erasure: raw answers need a key prefix: the bucket is shared")
	}
	who, targets := make([]needles, len(ds)), make([]*target, len(ds))
	for i, d := range ds {
		who[i] = newNeedles(d.p.userID, d.names)
		targets[i] = newTarget(d.p.userID, d.names, d.p.entry)
	}
	workers := r.Workers
	if workers <= 0 {
		workers = 16
	}
	var read atomic.Int64
	budget := semaphore.NewWeighted(rawBudget)
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	var listErr error
	for _, prefix := range r.Prefixes {
		for o := range r.S3.ListObjects(ctx, r.Bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
			if o.Err != nil {
				listErr = fmt.Errorf("erasure: list raw answers: %w", o.Err)
				break
			}
			if o.LastModified.Before(since) {
				continue
			}
			key, size := o.Key, min(max(o.Size, 1), rawBudget)
			g.Go(func() error {
				if err := budget.Acquire(ctx, size); err != nil {
					return err
				}
				defer budget.Release(size)
				err := r.cleanObject(ctx, key, who, targets, ds)
				if c := read.Add(1); c%50_000 == 0 {
					slog.Info("erasure: reading raw answers", "objects", c)
				}
				return err
			})
		}
	}
	return errors.Join(g.Wait(), listErr)
}

func (r *RawStore) cleanObject(ctx context.Context, key string, who []needles, targets []*target, ds []*passed) error {
	fail := func(err error) error { return fmt.Errorf("erasure: raw answers: %w", err) }
	o, err := r.S3.GetObject(ctx, r.Bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return fail(err)
	}
	defer func() { _ = o.Close() }()
	zr, err := zstd.NewReader(o, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
	if err != nil {
		return fail(err)
	}
	defer zr.Close()
	body, err := io.ReadAll(zr)
	if err != nil {
		if minio.ToErrorResponse(err).Code == "NoSuchKey" {
			return nil // expired meanwhile
		}
		return fail(err)
	}
	var kept [][]byte
	rewritten, deleted := make([]int64, len(who)), make([]int64, len(who))
	changed := false
	for _, line := range bytes.SplitAfter(body, []byte("\n")) {
		for i, w := range who {
			if len(line) == 0 || !w.in(line) {
				continue
			}
			out, did := targets[i].cut(line)
			if !did {
				continue // named only in text someone wrote
			}
			if line, changed = out, true; out == nil {
				deleted[i]++
			} else {
				rewritten[i]++
			}
		}
		if len(line) > 0 {
			kept = append(kept, line)
		}
	}
	switch {
	case !changed:
		return nil
	case len(kept) == 0:
		err = r.S3.RemoveObject(ctx, r.Bucket, key, minio.RemoveObjectOptions{})
	default:
		var out bytes.Buffer
		zw, _ := zstd.NewWriter(&out, zstd.WithEncoderConcurrency(1))
		_, _ = zw.Write(bytes.Join(kept, nil))
		_ = zw.Close()
		_, err = r.S3.PutObject(ctx, r.Bucket, key, &out, int64(out.Len()), minio.PutObjectOptions{ContentType: "application/zstd"})
	}
	if err != nil {
		return fail(err)
	}
	for i := range ds {
		atomic.AddInt64(&ds[i].rawRewritten, rewritten[i])
		atomic.AddInt64(&ds[i].rawDeleted, deleted[i])
	}
	return nil
}

// needles are how an answer can name one account.
type needles struct {
	ids  [][]byte // as whole numbers
	text [][]byte // anywhere
	at   [][]byte // "@handle", as a whole handle
}

func newNeedles(userID int64, refs []string) needles {
	n := needles{ids: [][]byte{strconv.AppendInt(nil, userID, 10)}}
	for _, r := range refs {
		how, v, _ := strings.Cut(r, ":")
		switch {
		case v == "":
		case how == "sec":
			n.text = append(n.text, []byte(v))
		case how == "u":
			// As a JSON value, never as a key, and the same inside a page's
			// text (escaped): handles can be ordinary words.
			n.text = append(n.text, []byte(`:"`+v+`"`), []byte(`:\"`+v+`\"`), []byte(`"u:`+v+`"`))
			n.at = append(n.at, []byte("@"+v))
		}
	}
	return n
}

func (n needles) in(line []byte) bool {
	for _, t := range n.text {
		if bytes.Contains(line, t) {
			return true
		}
	}
	word := func(b byte) bool {
		return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
	}
	return names(line, n.ids) || whole(line, n.at, word)
}

// names reports whether line holds one of ids as a whole number.
func names(line []byte, ids [][]byte) bool {
	return whole(line, ids, func(b byte) bool { return b >= '0' && b <= '9' })
}

// whole reports whether line holds one of ts with no character of the same
// kind beside it.
func whole(line []byte, ts [][]byte, same func(byte) bool) bool {
	for _, t := range ts {
		for from := 0; ; {
			i := bytes.Index(line[from:], t)
			if i < 0 {
				break
			}
			i += from
			end := i + len(t)
			if (i == 0 || !same(line[i-1])) && (end == len(line) || !same(line[end])) {
				return true
			}
			from = i + 1
		}
	}
	return false
}

// nameKey is the keyed hash a handle ("u:...") or secUid ("sec:...") of an
// erased account is remembered by.
func nameKey(secret []byte, ref string) []byte {
	h := hmac.New(sha256.New, secret)
	_, _ = h.Write([]byte("erased-name|" + ref))
	return h.Sum(nil)
}

// rememberNames keeps the hashes of the subject's handles and secUids.
func (a *Applier) rememberNames(ctx context.Context, tx pgx.Tx, refs []string, standIn int64) error {
	var keys [][]byte
	for _, r := range refs {
		if strings.HasPrefix(r, "u:") || strings.HasPrefix(r, "sec:") {
			keys = append(keys, nameKey(a.Secret, r))
		}
	}
	_, err := tx.Exec(ctx, `INSERT INTO erased_names (name_key, stand_in_user_id)
		SELECT DISTINCT k, $2::bigint FROM unnest($1::bytea[]) AS k
		ON CONFLICT (name_key) DO UPDATE SET stand_in_user_id = EXCLUDED.stand_in_user_id`, keys, standIn)
	return err
}

// RawLines cleans captured answers before they are kept
// (rawsink.Sink.Filter), as RawStore does those kept before. tt knows the
// erased only by keyed hashes, so every id, handle and secUid in a line is
// hashed and looked up.
func (s *Suppressor) RawLines(ctx context.Context, lines [][]byte) ([][]byte, error) {
	var some bool
	if err := s.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM erasures WHERE applied_at IS NOT NULL)`).Scan(&some); err != nil {
		return nil, fmt.Errorf("erasure: lookup: %w", err)
	}
	if !some {
		return lines, nil
	}
	refs := make([]map[string]bool, len(lines))
	ids, names := map[string]string{}, map[string]string{} // hash -> ref
	for i, l := range lines {
		refs[i] = map[string]bool{}
		if v, err := decodeJSON(l); err == nil {
			named(v, "", refs[i])
		}
		for r := range refs[i] {
			if n, ok := strings.CutPrefix(r, "id:"); !ok {
				names[string(nameKey(s.Secret, r))] = r
			} else if id, err := strconv.ParseInt(n, 10, 64); err == nil && id > 0 {
				ids[string(emit.AuthorKey(s.Secret, id))] = r
			}
		}
	}
	erased := map[string]Entry{} // ref -> account
	byID, err := s.lookup(ctx, hashes(ids))
	if err != nil {
		return nil, err
	}
	for k, e := range byID {
		erased[ids[k]] = e
	}
	rows, err := s.DB.Query(ctx, `SELECT n.name_key, e.replacement_id, e.stand_in_user_id, e.stand_in_key
		FROM erased_names n JOIN erasures e ON e.stand_in_user_id = n.stand_in_user_id
		WHERE n.name_key = ANY($1) AND e.applied_at IS NOT NULL`, hashes(names))
	if err != nil {
		return nil, fmt.Errorf("erasure: lookup: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var k []byte
		var e Entry
		if err := rows.Scan(&k, &e.ReplacementID, &e.StandIn, &e.StandInKey); err != nil {
			return nil, err
		}
		erased[names[string(k)]] = e
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([][]byte, 0, len(lines))
	for i, l := range lines {
		targets := map[int64]*target{}
		for r := range refs[i] {
			e, ok := erased[r]
			if !ok {
				continue
			}
			t := targets[e.StandIn]
			if t == nil {
				t = &target{entry: e}
				targets[e.StandIn] = t
			}
			switch how, v, _ := strings.Cut(r, ":"); how {
			case "id":
				t.id = v
			case "sec":
				t.secs = append(t.secs, v)
			case "u":
				t.handles = append(t.handles, v)
			}
		}
		for _, t := range targets {
			c, did := t.cut(l)
			if !did {
				continue
			}
			if l = c; l == nil {
				metrics.ErasureSuppressed.WithLabelValues("raw_answer", "dropped").Inc()
				break
			}
			metrics.ErasureSuppressed.WithLabelValues("raw_answer", "rewritten").Inc()
		}
		if l != nil {
			out = append(out, l)
		}
	}
	return out, nil
}

func hashes(m map[string]string) [][]byte {
	out := make([][]byte, 0, len(m))
	for k := range m {
		out = append(out, []byte(k))
	}
	return out
}
