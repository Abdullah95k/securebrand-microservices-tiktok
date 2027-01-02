package media

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/types/known/timestamppb"

	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
)

// A link that keeps failing is given up, so that its record does not hold
// the queue behind it (2026-12-25: seven pictures on hosts that no longer
// exist). While TikTok itself can't be reached nothing is given up, and a
// failure of tks's own store never is.
func TestGiveUpOnDeadLinks(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		w.Header().Set("Content-Type", "image/jpeg")
		switch r.URL.Path {
		case "/broken":
			http.Error(w, "no", http.StatusBadGateway)
		case "/cut": // says more than it sends
			w.Header().Set("Content-Length", "1000")
			_, _ = w.Write([]byte("short"))
		case "/flaky":
			if n < 3 {
				http.Error(w, "no", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte("picture"))
		default:
			_, _ = w.Write([]byte("picture"))
		}
	}))
	defer srv.Close()
	// A resolver that answers "no such host" for the dead host only.
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		if strings.HasPrefix(addr, "dead.") {
			hits.Add(1)
			return nil, &net.OpError{Op: "dial", Net: network, Err: &net.DNSError{Err: "no such host", Name: addr, IsNotFound: true}}
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}}}
	up := true
	d := e.downloader(client)
	d.RetryPause, d.Reachable = time.Millisecond, func(context.Context) bool { return up }
	for i, c := range []struct {
		name, url  string
		up         bool
		retried    bool // left to the consumer
		status     string
		wantedHits int64
	}{
		{"a host that is gone", "http://dead.example/a.jpg", true, false, "failed", 1},
		{"a host that is gone, in an outage", "http://dead.example/b.jpg", false, true, "", 1},
		{"a host that always fails", srv.URL + "/broken", true, false, "failed", sourceTries},
		{"a host that always fails, in an outage", srv.URL + "/broken", false, true, "", sourceTries},
		{"a body cut short", srv.URL + "/cut", true, false, "failed", sourceTries},
		{"a host that recovers", srv.URL + "/flaky", true, false, "ready", 3},
	} {
		up = c.up
		hits.Store(0)
		id := "00000000-0000-5000-8000-00000000090" + string(rune('0'+i))
		m := &ttv1.Media{MediaId: id, Kind: ttv1.MediaKind_MEDIA_KIND_AVATAR, Variant: "original", UserId: 7, SourceUrl: c.url + "?sig=secret"}
		err := d.Handle(ctx, mediaRecord(t, m, "", ""))
		if (err != nil) != c.retried {
			t.Errorf("%s: error %v, want retried %v", c.name, err, c.retried)
		}
		if err != nil && strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: the error shows the link's signature", c.name)
		}
		st, last := status(t, e.db, id)
		if st != c.status || strings.Contains(last, "secret") {
			t.Errorf("%s: status %q (%s), want %q", c.name, st, last, c.status)
		}
		if n := hits.Load(); n != c.wantedHits {
			t.Errorf("%s: %d tries, want %d", c.name, n, c.wantedHits)
		}
	}
	// tks's own store failing: retried, whatever is reachable.
	d.Bucket = "no-such-bucket"
	hits.Store(0)
	m := &ttv1.Media{MediaId: "00000000-0000-5000-8000-000000000919", Kind: ttv1.MediaKind_MEDIA_KIND_AVATAR, Variant: "original",
		UserId: 7, SourceUrl: srv.URL + "/ok"}
	if err := d.Handle(ctx, mediaRecord(t, m, "", "")); err == nil || errors.As(err, new(permanentError)) {
		t.Errorf("our store failing: %v, want the record retried", err)
	}
	if st, _ := status(t, e.db, m.MediaId); st != "" {
		t.Errorf("our store failing marked the file %q", st)
	}
}

// A file a post names that can't be had is given up after three reads'
// links failed, one too large at once: it is then announced as never stored,
// once, and not tried again. A link that expired while tks was behind does
// not count, and a file no post or comment names is not announced.
func TestNeverStoredIsAnnounced(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "image/jpeg")
		if r.URL.Path == "/big" {
			_, _ = w.Write(make([]byte, 5000))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	d := e.downloader(srv.Client())
	d.MaxBytes = 1000
	d.Contract = &Contract{Producer: e.prod, Options: conformance.Options{Production: true}}
	sent := counter(t, content.TopicMediaDeleted)
	post := int64(7400000000000000001)
	try := func(id, path string, kind ttv1.MediaKind, expired bool, wantStatus string, wantSent float64) {
		t.Helper()
		m := &ttv1.Media{MediaId: id, Kind: kind, Variant: "original", UserId: 7, PostId: &post, SourceUrl: srv.URL + path}
		if expired {
			m.SourceExpiresAt = timestamppb.New(time.Now().Add(-time.Hour))
		}
		if err := d.Handle(ctx, mediaRecord(t, m, "", "")); err != nil {
			t.Fatal(err)
		}
		if st, _ := status(t, e.db, id); st != wantStatus {
			t.Errorf("%s: status %q, want %q", path, st, wantStatus)
		}
		if n := counter(t, content.TopicMediaDeleted) - sent; n != wantSent {
			t.Errorf("%s: %v announced in all, want %v", path, n, wantSent)
		}
	}
	const gone, big, dynamic = "00000000-0000-5000-8000-000000000a01", "00000000-0000-5000-8000-000000000a02", "00000000-0000-5000-8000-000000000a03"
	cover, photo := ttv1.MediaKind_MEDIA_KIND_COVER, ttv1.MediaKind_MEDIA_KIND_PHOTO
	try(gone, "/gone", cover, false, "failed", 0)
	for range 4 {
		try(gone, "/gone", cover, true, "source_expired", 0)
	}
	try(gone, "/gone", cover, false, "failed", 0)
	try(gone, "/gone", cover, false, "given_up", 1)
	before := hits.Load()
	try(gone, "/gone", cover, false, "given_up", 1)
	if hits.Load() != before {
		t.Error("a file given up was asked for again")
	}
	try(big, "/big", photo, false, "given_up", 2)
	for _, want := range []string{"failed", "failed", "given_up"} {
		try(dynamic, "/gone", ttv1.MediaKind_MEDIA_KIND_DYNAMIC_COVER, false, want, 2)
	}
}

func counter(t *testing.T, topic string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.ContentEvents.WithLabelValues(topic, "sent").Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}
