package xplat

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"

	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/discovery"
)

// TikTok is TikTok's code in the contract's registry.
const TikTok = "tt"

// Observer is what the inbox hands a candidate to (discovery.Discoverer).
type Observer interface {
	Observe(ctx context.Context, f discovery.Finding) (discovery.Observed, error)
}

// Inbox reads discovery.candidate.v1 and passes the candidates other
// collectors found for TikTok to discovery as the source "handoff" (owner
// D-027: consume the candidates aimed at TikTok). tks's own candidates and
// outcomes another collector published for its own platform are skipped;
// the found account then takes the usual entry check, and the candidate
// publisher sends its outcome back on the same topic.
type Inbox struct {
	D Observer
}

// Handle is the consumer's handler for one record.
func (in *Inbox) Handle(ctx context.Context, rec *kgo.Record) error {
	var c discoveryv1.Candidate
	if err := proto.Unmarshal(rec.Value, &c); err != nil {
		return nil // not a candidate: nothing to do (never retried)
	}
	f, ok := Finding(&c)
	if !ok {
		return nil
	}
	if _, err := in.D.Observe(ctx, f); err != nil && !errors.Is(err, discovery.ErrNoReference) {
		return err
	}
	return nil
}

// Finding is the discovery finding a candidate for TikTok gives, or false
// when it is not one to take: aimed at another platform, published by tks
// itself, already decided, or naming no TikTok account.
func Finding(c *discoveryv1.Candidate) (discovery.Finding, bool) {
	if c.GetTargetPlatform() != TikTok || c.GetFoundBy() == "tks" || c.GetFoundBy() == "" {
		return discovery.Finding{}, false
	}
	if o := c.GetOutcome(); o != discoveryv1.Outcome_OUTCOME_UNSPECIFIED && o != discoveryv1.Outcome_OUTCOME_PENDING {
		return discovery.Finding{}, false
	}
	a := c.GetAccount()
	f := discovery.Finding{How: Handoff, Via: c.GetFoundBy(), Seen: 1}
	if sp := c.GetSourcePlatform(); sp != "" {
		f.Via += ":" + sp
	}
	if c.GetFoundAt() != nil {
		f.At = c.GetFoundAt().AsTime()
	}
	if id, err := strconv.ParseInt(a.GetNativeId(), 10, 64); err == nil && id > 0 {
		f.UserID = id
	}
	f.SecUID = a.GetAltIds()["sec_uid"]
	f.Username = strings.TrimPrefix(strings.TrimSpace(a.GetHandle()), "@")
	if f.Username == "" {
		f.Username = usernameFromURL(a.GetUrl())
	}
	if f.SecUID == "" && f.Username == "" {
		return discovery.Finding{}, false
	}
	ev := map[string]string{"found_by": c.GetFoundBy(), "source": c.GetSource().String()}
	if sp := c.GetSourcePlatform(); sp != "" {
		ev["source_platform"] = sp
	}
	for _, e := range c.GetEvidence() {
		if e.GetUrl() != "" {
			ev["url"] = e.GetUrl()
			break
		}
	}
	f.Evidence, _ = json.Marshal(ev)
	return f, true
}

// usernameFromURL reads "tiktok.com/@name" links.
func usernameFromURL(s string) string {
	if s == "" {
		return ""
	}
	if !strings.Contains(s, "://") {
		s = "https://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return ""
	}
	host := strings.TrimPrefix(strings.ToLower(u.Hostname()), "www.")
	if host != "tiktok.com" && host != "m.tiktok.com" {
		return ""
	}
	seg, _, _ := strings.Cut(strings.TrimPrefix(u.Path, "/"), "/")
	if name, ok := strings.CutPrefix(seg, "@"); ok {
		return name
	}
	return ""
}
