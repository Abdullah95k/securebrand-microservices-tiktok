package app

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/abdullah95k/securebrand-microservices-tiktok/configs"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/kafka"
)

// Kafka keeps a crawl task at least as long as the reaper lets its job
// live: an older one would be deleted unread, its comments never collected.
func TestTaskRetentionOutlivesJobs(t *testing.T) {
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	b, err := configs.FS.ReadFile("tt/topics.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Topics []kafka.TopicSpec `yaml:"topics"`
	}
	if err := yaml.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, tp := range f.Topics {
		stage, ok := strings.CutPrefix(tp.Name, "tks.task.")
		if !ok || !strings.Contains(stage, ".p") {
			continue
		}
		n++
		want := cfg.Scheduler.ReaperMaxAge
		if strings.HasSuffix(stage, ".p2") {
			want = max(want, cfg.Scheduler.ReaperMaxAgeBackfill)
		}
		if tp.Retention < want {
			t.Errorf("%s keeps tasks %v, their jobs may live %v", tp.Name, tp.Retention, want)
		}
	}
	if n != 9 {
		t.Errorf("%d task topics, want 9", n)
	}
}
