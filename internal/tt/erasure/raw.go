package erasure

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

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
// is deleted from it: the line goes, and the object with it when nothing is
// left.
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

// Clean deletes the answers naming any of the subjects from the objects
// changed since a time (zero: all), and counts each subject's in raw.
func (r *RawStore) Clean(ctx context.Context, ds []*passed, since time.Time) error {
	if r == nil || len(ds) == 0 {
		return nil
	}
	if slices.Contains(r.Prefixes, "") {
		return errors.New("erasure: raw answers need a key prefix: the bucket is shared")
	}
	who := make([]needles, len(ds))
	for i, d := range ds {
		who[i] = newNeedles(d.p.userID, d.names)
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
				err := r.cleanObject(ctx, key, who, ds)
				if c := read.Add(1); c%50_000 == 0 {
					slog.Info("erasure: reading raw answers", "objects", c)
				}
				return err
			})
		}
	}
	return errors.Join(g.Wait(), listErr)
}

func (r *RawStore) cleanObject(ctx context.Context, key string, who []needles, ds []*passed) error {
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
	found := make([]int64, len(who))
	changed := false
	for _, line := range bytes.SplitAfter(body, []byte("\n")) {
		keep := len(line) > 0
		for i, w := range who {
			if w.in(line) {
				found[i]++
				keep, changed = false, true
			}
		}
		if keep {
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
	for i, n := range found {
		atomic.AddInt64(&ds[i].raw, n)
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

var numbers = regexp.MustCompile(`[0-9]{4,19}`)

// RawLines returns the captured answers that name no erased account
// (rawsink.Sink.Filter): tt.erasures knows the erased only by their keyed
// hash, so every number in a line is hashed and looked up.
func (s *Suppressor) RawLines(ctx context.Context, lines [][]byte) ([][]byte, error) {
	var any bool
	if err := s.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM erasures WHERE applied_at IS NOT NULL)`).Scan(&any); err != nil {
		return nil, fmt.Errorf("erasure: lookup: %w", err)
	}
	if !any {
		return lines, nil
	}
	hashed := map[string][]byte{}
	for _, l := range lines {
		for _, n := range numbers.FindAll(l, -1) {
			if _, ok := hashed[string(n)]; !ok {
				if id, err := strconv.ParseInt(string(n), 10, 64); err == nil {
					hashed[string(n)] = emit.AuthorKey(s.Secret, id)
				}
			}
		}
	}
	keys := make([][]byte, 0, len(hashed))
	for _, k := range hashed {
		keys = append(keys, k)
	}
	erased, err := s.lookup(ctx, keys)
	if err != nil || len(erased) == 0 {
		return lines, err
	}
	var ids [][]byte
	for n, k := range hashed {
		if _, ok := erased[string(k)]; ok {
			ids = append(ids, []byte(n))
		}
	}
	out := make([][]byte, 0, len(lines))
	for _, l := range lines {
		if names(l, ids) {
			metrics.ErasureSuppressed.WithLabelValues("raw_answer", "dropped").Inc()
			continue
		}
		out = append(out, l)
	}
	return out, nil
}
