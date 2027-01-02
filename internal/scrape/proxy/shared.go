package proxy

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
)

// WithShared returns cfg with the shared addresses' tier (cfg.Shared), its
// endpoints read from their file. Without the file the tier is missing and
// its work waits: the platform mounts the Secret as optional, so that a
// crawler starts without it. No message holds an address: each has the
// provider's credentials.
func WithShared(cfg config.Proxy) (config.Proxy, error) {
	s := cfg.Shared
	if s.Addresses <= 0 {
		return cfg, nil
	}
	f, err := os.Open(s.File)
	if errors.Is(err, fs.ErrNotExist) {
		slog.Error("proxy: no shared addresses: their file is missing; their work waits")
		return cfg, nil
	}
	if err != nil {
		return cfg, errors.New("proxy: the shared addresses' file can't be read")
	}
	defer func() { _ = f.Close() }()
	var urls []string
	sc := bufio.NewScanner(f)
	for sc.Scan() && len(urls) < s.Addresses {
		if line := strings.TrimSpace(sc.Text()); line != "" && !strings.HasPrefix(line, "#") {
			urls = append(urls, line)
		}
	}
	if err := sc.Err(); err != nil {
		return cfg, fmt.Errorf("proxy: shared addresses: %w", err)
	}
	if len(urls) == 0 {
		slog.Error("proxy: no shared addresses: their file is empty; their work waits")
		return cfg, nil
	}
	cfg.Tiers = append(append([]config.ProxyTier{}, cfg.Tiers...),
		config.ProxyTier{Name: config.SharedTier, Kind: "static_list", Endpoints: urls})
	slog.Info("proxy: shared addresses", "used", len(urls))
	return cfg, nil
}
