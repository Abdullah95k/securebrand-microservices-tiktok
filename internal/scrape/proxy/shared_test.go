package proxy

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/detect"
)

// The shared addresses' tier: as many of the file's as asked for, marked
// apart, one exit each though they share a host name; none without the
// setting or the file, and nothing of the others changes.
func TestWithShared(t *testing.T) {
	file := filepath.Join(t.TempDir(), "list")
	if err := os.WriteFile(file, []byte("# the provider's\nhttp://u:secret@gw.example:10001\n\nhttp://u:secret@gw.example:10002\r\nhttp://u:secret@gw.example:10003\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	isp := config.ProxyTier{Name: "isp", Kind: "static_list", Endpoints: []string{"http://u:p@192.0.2.1:10001"}}
	with := func(n int, file string) *Pool {
		t.Helper()
		cfg, err := WithShared(config.Proxy{Tiers: []config.ProxyTier{isp}, Routing: map[string][]string{"default": {"isp"}},
			Shared: config.SharedExits{Addresses: n, File: file}})
		if err != nil {
			t.Fatal(err)
		}
		p, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, tc := range []struct {
		n, exits int
		file     string
	}{{0, 0, file}, {2, 2, file}, {500, 3, file}, {2, 0, file + "-missing"}} {
		p := with(tc.n, tc.file)
		if got := p.Exits()[config.SharedTier].Usable; got != tc.exits || p.Has(config.SharedTier) != (tc.exits > 0) {
			t.Errorf("%d addresses of %s: %d exits, want %d", tc.n, filepath.Base(tc.file), got, tc.exits)
		}
		if p.Exits()["isp"].Usable != 1 {
			t.Error("the isp tier changed")
		}
	}
	p := with(3, file)
	var apart int
	p.Apart = func(detect.Class, bool) { apart++ }
	ep, err := p.Next(config.SharedTier)
	if err != nil || !ep.Apart || strings.HasSuffix(ep.URL, "\r") {
		t.Fatalf("endpoint %+v (%v), want one marked apart", ep.Redacted(), err)
	}
	p.Observe(ep, detect.Checkpoint)
	p.ObservePageLoad(ep, detect.OK)
	own, err := p.Next("isp")
	if err != nil || own.Apart {
		t.Fatalf("own exit %+v (%v)", own.Redacted(), err)
	}
	p.Observe(own, detect.Checkpoint)
	if apart != 2 {
		t.Errorf("%d answers for the group's brake, want its own 2", apart)
	}
	if any, ok := p.Any(); !ok || any.Tier != "isp" {
		t.Errorf("Any is on %q, want an exit of the default work", any.Tier)
	}

	if err := os.WriteFile(file, []byte("gw.example:10001:u:secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := WithShared(config.Proxy{Shared: config.SharedExits{Addresses: 1, File: file}})
	if err == nil {
		_, err = New(cfg)
	}
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Errorf("a line that is no URL: %v, want an error without its text", err)
	}
}
