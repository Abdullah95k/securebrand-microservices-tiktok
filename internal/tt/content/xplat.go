package content

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// XPlat publishes the accounts on other platforms that TikTok accounts
// name (internal/tt/xplat, table xplat_found) on discovery.candidate.v1,
// for the target platform's collector (owner D-027: cross-platform
// hand-offs). A found account goes out when first seen and again whenever
// another TikTok account names it. Only platforms the contract's registry
// lists as active are published (a reserved code fails conformance in
// production); the others stay recorded until the registry activates
// them. It runs on the scheduler's leader.
type XPlat struct {
	E *Emitter
	// Batch is how many found accounts a round reads (default 500).
	Batch int
}

// ActiveTargets are the platforms other than TikTok whose collectors are
// active in the contract's registry.
func ActiveTargets() []string {
	r, _ := conformance.Load()
	var out []string
	for _, p := range r.Platforms {
		if p.Status == "active" && p.Code != Platform {
			out = append(out, p.Code)
		}
	}
	return out
}

type xplatRow struct {
	platform, ref, url, source string
	handle, username           *string
	userID                     int64
	postID                     *int64
	accounts                   int
	sightings                  int64
	first, changed             time.Time
	monitored                  bool
}

// Tick publishes what is new or changed; it returns how many it sent.
func (x *XPlat) Tick(ctx context.Context) (int, error) {
	batch := x.Batch
	if batch <= 0 {
		batch = 500
	}
	targets := ActiveTargets()
	sent := 0
	for {
		rows, err := x.E.DB.Query(ctx, `SELECT f.target_platform, f.ref, f.url, f.source, f.handle, a.username, f.user_id,
				f.post_id, f.accounts, f.sightings, f.first_seen_at, f.changed_at,
				EXISTS (SELECT 1 FROM account_schedule s WHERE s.user_id = f.user_id AND s.enabled)
			FROM xplat_found f LEFT JOIN accounts a ON a.user_id = f.user_id
			WHERE (f.published_at IS NULL OR f.published_at < f.changed_at) AND f.target_platform = ANY($1)
			ORDER BY f.changed_at, f.target_platform, f.ref LIMIT $2`, targets, batch)
		if err != nil {
			return sent, err
		}
		fs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (xplatRow, error) {
			var f xplatRow
			return f, r.Scan(&f.platform, &f.ref, &f.url, &f.source, &f.handle, &f.username, &f.userID, &f.postID,
				&f.accounts, &f.sightings, &f.first, &f.changed, &f.monitored)
		})
		if err != nil || len(fs) == 0 {
			return sent, err
		}
		evs := make([]*Event, 0, len(fs))
		for _, f := range fs {
			evs = append(evs, f.event())
		}
		if err := x.E.Send(ctx, evs); err != nil {
			return sent, err
		}
		for _, f := range fs {
			if _, err := x.E.DB.Exec(ctx, `UPDATE xplat_found SET published_at = $3
				WHERE target_platform = $1 AND ref = $2 AND (published_at IS NULL OR published_at < $3)`,
				f.platform, f.ref, f.changed); err != nil {
				return sent, err
			}
		}
		sent += len(fs)
		if len(fs) < batch {
			return sent, nil
		}
	}
}

func (f xplatRow) event() *Event {
	acct := &contentv1.AccountRef{Platform: f.platform, Url: f.url}
	if f.handle != nil {
		acct.Handle = *f.handle
	}
	switch {
	case strings.HasPrefix(f.ref, "id:"):
		acct.NativeId = strings.TrimPrefix(f.ref, "id:")
		acct.Id = f.platform + ":account:" + acct.NativeId
	case strings.HasPrefix(f.ref, "channel:"):
		acct.NativeId = strings.TrimPrefix(f.ref, "channel:")
		acct.Id = f.platform + ":account:" + acct.NativeId
	}
	src := discoveryv1.Source_SOURCE_PROFILE_LINK
	contentID := ID("account", strconv.FormatInt(f.userID, 10))
	if f.source == "link_in_content" {
		src = discoveryv1.Source_SOURCE_LINK_IN_CONTENT
		if f.postID != nil {
			contentID = ID("post", strconv.FormatInt(*f.postID, 10))
		}
	}
	ev := &discoveryv1.Evidence{ContentId: contentID, Sightings: f.sightings, DistinctSources: int64(f.accounts), Via: f.source}
	if f.username != nil && *f.username != "" {
		ev.Url = AccountURL(*f.username)
	}
	m := &discoveryv1.Candidate{
		TargetPlatform: f.platform, Account: acct, FoundAt: timestamppb.New(f.first), FoundBy: Collector,
		SourcePlatform: Platform, Source: src, Evidence: []*discoveryv1.Evidence{ev},
		Outcome: discoveryv1.Outcome_OUTCOME_PENDING,
		Provenance: &contentv1.Provenance{Collector: Collector, CollectorVersion: collectorVersion,
			Acquisition: contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT},
	}
	if f.monitored {
		// Named by an account tks monitors for Iraq: the target collector
		// still runs its own relevance check.
		m.Relevance = &contentv1.Relevance{MatchedRules: []string{"named_by_monitored_tiktok_account"}}
	}
	key := f.platform + "/" + f.ref
	e := &Event{Gate: "candidate/" + key, Topic: TopicCandidate, Key: key, Observed: f.changed.UTC(), Msg: m}
	e.Hash = hashOf(m, func(x proto.Message) {
		c := x.(*discoveryv1.Candidate)
		c.Provenance = nil
		for _, ev := range c.Evidence {
			ev.Sightings = 0
		}
	})
	e.seal = func(hash string) {
		sum := sha256.Sum256([]byte(key + "|" + strconv.FormatInt(e.Observed.UnixMicro(), 10) + "|" + hash))
		m.EventId = hex.EncodeToString(sum[:])
	}
	return e
}
