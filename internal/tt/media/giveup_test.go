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

	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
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
