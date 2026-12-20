package discovery

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	contracts "github.com/abdullah95k/securebrand-contracts"
	analysisv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/analysis/v1"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// An ambiguous term alone matches nothing; beside another term it counts.
func TestMatcherAmbiguous(t *testing.T) {
	m := NewMatcher([]string{Normalize("basra"), Normalize("nour")}).WithAmbiguous([]string{Normalize("nour")})
	if got := m.Match("good morning nour"); len(got) != 0 {
		t.Errorf("ambiguous alone: %v", got)
	}
	if got := m.Match("nour from basra"); len(got) != 2 {
		t.Errorf("beside another term: %v", got)
	}
	if got := m.MatchTags([]string{"#nour"}); len(got) != 0 {
		t.Errorf("ambiguous tag alone: %v", got)
	}
}

// The keyword file is read with contracts.ParseKeywordLine: new terms are
// added enabled, a listed term takes the file's group and keeps its state,
// comments, blanks and languages tks does not search in are skipped; a
// change to the file loads again.
func TestKeywordFile(t *testing.T) {
	c := newCandidates(t)
	ctx := context.Background()
	c.exec(`UPDATE discovery_keywords SET grp = 'old', enabled = false WHERE normalized = 'zakho' AND language = 'en'`)
	path := filepath.Join(t.TempDir(), "keywords.tsv")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("# the list\nZakho\ten\tzakho-city\nDemoTown\ten\n\nكلمة\tar\nmot\tfr\n")
	k := &KeywordFileLoader{DB: c.db, Path: path}
	if err := k.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	var grp, source string
	var enabled bool
	if err := c.db.QueryRow(ctx, `SELECT grp, source, enabled FROM discovery_keywords WHERE normalized = 'zakho'`).Scan(&grp, &source, &enabled); err != nil {
		t.Fatal(err)
	}
	if grp != "zakho-city" || source != KeywordOwner || enabled {
		t.Errorf("listed term: group %q source %s enabled %v", grp, source, enabled)
	}
	_, _, wantGroup, _ := contracts.ParseKeywordLine("DemoTown\ten")
	if err := c.db.QueryRow(ctx, `SELECT grp, source, enabled FROM discovery_keywords WHERE term = 'DemoTown'`).Scan(&grp, &source, &enabled); err != nil {
		t.Fatal(err)
	}
	if grp != wantGroup || source != KeywordFile || !enabled {
		t.Errorf("new term: group %q (want %q) source %s enabled %v", grp, wantGroup, source, enabled)
	}
	var n int
	_ = c.db.QueryRow(ctx, `SELECT count(*) FROM discovery_keywords WHERE term IN ('كلمة') OR term = 'mot'`).Scan(&n)
	if n != 1 {
		t.Errorf("Arabic added and French skipped: %d rows", n)
	}
	// Unchanged: not read again; changed: read again.
	if err := k.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	write("Zakho\ten\tzakho-city\nDemoTown\ten\nNewVille\ten\n")
	future := time.Now().Add(time.Minute)
	_ = os.Chtimes(path, future, future)
	if err := k.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	_ = c.db.QueryRow(ctx, `SELECT count(*) FROM discovery_keywords WHERE term = 'NewVille'`).Scan(&n)
	if n != 1 {
		t.Errorf("the changed file was not loaded")
	}
}

func kvRecord(t *testing.T, key string, m proto.Message) *kgo.Record {
	t.Helper()
	r := &kgo.Record{Topic: "pfx." + TopicKeywordVariants, Key: []byte(key)}
	if m != nil {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		r.Value = b
	}
	return r
}

// Analysis's variants become keywords (ambiguous ones never searched), a
// newer version replaces them, an older one is ignored, a tombstone drops
// them; candidate scores order the entry checks.
func TestAnalysisInbox(t *testing.T) {
	c := newCandidates(t)
	ctx := context.Background()
	in := &AnalysisInbox{DB: c.db}
	id := contracts.KeywordID("demo-city", "en", "DemoCity")
	kv := &analysisv1.KeywordVariants{KeywordId: id, Spelling: "DemoCity", Group: "demo-city", Language: "en", Version: 2,
		Variants: []*analysisv1.KeywordVariant{
			{Spelling: "demosity", Language: "ar-Latn", Kind: analysisv1.VariantKind_VARIANT_KIND_ARABIZI, Confidence: 0.8},
			{Spelling: "dem", Language: "en", Kind: analysisv1.VariantKind_VARIANT_KIND_NICKNAME, Ambiguous: true},
			{Spelling: "x", Language: "fr"},
		}}
	if err := in.Handle(ctx, kvRecord(t, id, kv)); err != nil {
		t.Fatal(err)
	}
	count := func(q string) int {
		t.Helper()
		var n int
		if err := c.db.QueryRow(ctx, `SELECT count(*) FROM discovery_keywords WHERE `+q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := count(`source = 'analysis' AND variant_of = '` + id + `'`); n != 2 {
		t.Fatalf("variants stored: %d", n)
	}
	if n := count(`term = 'dem' AND ambiguous`); n != 1 {
		t.Errorf("the ambiguous variant: %d", n)
	}
	c.d.Cfg.TT.Discovery.Enabled = true
	c.d.Cfg.TT.Discovery.Sources = map[string]bool{SourceSearch: true}
	if err := c.d.SeedTargets(ctx, []string{SourceSearch}, true); err != nil {
		t.Fatal(err)
	}
	var searched int
	_ = c.db.QueryRow(ctx, `SELECT count(*) FROM discovery_targets t JOIN discovery_keywords k ON t.key = k.id::text
		WHERE t.source = 'search' AND t.enabled AND k.term = 'dem'`).Scan(&searched)
	if searched != 0 {
		t.Error("an ambiguous variant is searched")
	}
	// An older version is ignored; a newer one replaces the set.
	old := proto.Clone(kv).(*analysisv1.KeywordVariants)
	old.Version, old.Variants = 1, nil
	if err := in.Handle(ctx, kvRecord(t, id, old)); err != nil {
		t.Fatal(err)
	}
	if n := count(`variant_of = '` + id + `'`); n != 2 {
		t.Errorf("an older version changed the variants: %d", n)
	}
	newer := proto.Clone(kv).(*analysisv1.KeywordVariants)
	newer.Version = 3
	newer.Variants = newer.Variants[:1]
	if err := in.Handle(ctx, kvRecord(t, id, newer)); err != nil {
		t.Fatal(err)
	}
	if n := count(`variant_of = '` + id + `'`); n != 1 {
		t.Errorf("a newer version: %d variants", n)
	}
	if err := in.Handle(ctx, kvRecord(t, id, nil)); err != nil {
		t.Fatal(err)
	}
	if n := count(`variant_of = '` + id + `'`); n != 0 {
		t.Errorf("after a tombstone: %d variants", n)
	}

	// Candidate scores: the analysed one is checked first.
	c.exec(`INSERT INTO discovery_candidates (account_ref, state, score, seen, first_seen_at, last_seen_at) VALUES
		('u:plain', 'pending', 2, 9, $1, $1), ('u:scored', 'pending', 0.1, 1, $1, $1)`, c.now)
	score := 0.9
	cs := &analysisv1.CandidateScore{TargetPlatform: "tt", Account: &contentv1.AccountRef{Platform: "tt", Handle: "scored"},
		Relevance: &contentv1.Relevance{Score: &score}, Band: "high", ScoredAt: timestamppb.New(c.now)}
	b, _ := proto.Marshal(cs)
	if err := in.Handle(ctx, &kgo.Record{Topic: "pfx." + TopicCandidateScore, Key: []byte("tt/u:scored"), Value: b}); err != nil {
		t.Fatal(err)
	}
	claimed, err := c.d.Claim(ctx, 1)
	if err != nil || len(claimed) != 1 || claimed[0].Ref != "u:scored" {
		t.Fatalf("claimed %+v, %v; want the analysed candidate first", claimed, err)
	}
}

// Before the platform creates the keyword-list Secret the file is missing:
// the loader reads no list and the scheduler runs on.
func TestKeywordFileMissing(t *testing.T) {
	k := &KeywordFileLoader{Path: filepath.Join(t.TempDir(), "keywords.tsv")}
	if err := k.Tick(context.Background()); err != nil {
		t.Fatalf("a missing keyword file: %v", err)
	}
}

func dkRecord(t *testing.T, key string, m proto.Message) *kgo.Record {
	t.Helper()
	r := kvRecord(t, key, m)
	r.Topic = "pfx." + TopicDiscoveredKeywords
	return r
}

// Discovered keywords (owner D-094): stored as keywords of source
// discovered, never over the owner's spelling; an older version is
// ignored; a respelling replaces the old spelling; past expires_at the term
// is turned off and a newer record turns it on again; pinned ones never
// expire; a tombstone removes the term; the best score is searched first.
func TestDiscoveredKeywords(t *testing.T) {
	c := newCandidates(t)
	ctx := context.Background()
	in := &AnalysisInbox{DB: c.db}
	now := time.Now().UTC()
	id := contracts.KeywordID("brand-x", "en", "brandxdeal")
	dk := &analysisv1.DiscoveredKeyword{KeywordId: id, Spelling: "brandxdeal", Group: "brand-x", Language: "en", Score: 0.9,
		Version: 1, ExpiresAt: timestamppb.New(now.Add(48 * time.Hour))}
	if err := in.Handle(ctx, dkRecord(t, id, dk)); err != nil {
		t.Fatal(err)
	}
	row := func(q string) (string, bool) {
		t.Helper()
		var term string
		var enabled bool
		err := c.db.QueryRow(ctx, `SELECT term, enabled FROM discovery_keywords WHERE source = 'discovered' AND variant_of = $1`+q, id).Scan(&term, &enabled)
		if err != nil {
			return "", false
		}
		return term, enabled
	}
	if term, on := row(""); term != "brandxdeal" || !on {
		t.Fatalf("stored: %q %v", term, on)
	}
	// A low-score term on the owner's spelling leaves the owner's keyword.
	owned := &analysisv1.DiscoveredKeyword{KeywordId: "g:en:zakho", Spelling: "Zakho", Language: "en", Group: "g", Version: 1}
	if err := in.Handle(ctx, dkRecord(t, owned.KeywordId, owned)); err != nil {
		t.Fatal(err)
	}
	var source string
	_ = c.db.QueryRow(ctx, `SELECT source FROM discovery_keywords WHERE normalized = 'zakho' AND language = 'en'`).Scan(&source)
	if source == KeywordDiscovered {
		t.Error("a discovered term took over the owner's spelling")
	}
	// An older version is ignored; a newer one respells it.
	old := proto.Clone(dk).(*analysisv1.DiscoveredKeyword)
	old.Spelling, old.Version = "stale", 0
	if err := in.Handle(ctx, dkRecord(t, id, old)); err != nil {
		t.Fatal(err)
	}
	if term, _ := row(""); term != "brandxdeal" {
		t.Errorf("an older version changed it: %q", term)
	}
	re := proto.Clone(dk).(*analysisv1.DiscoveredKeyword)
	re.Spelling, re.Version = "brandxdeals", 2
	if err := in.Handle(ctx, dkRecord(t, id, re)); err != nil {
		t.Fatal(err)
	}
	var n int
	_ = c.db.QueryRow(ctx, `SELECT count(*) FROM discovery_keywords WHERE source = 'discovered' AND variant_of = $1`, id).Scan(&n)
	if term, _ := row(""); term != "brandxdeals" || n != 1 {
		t.Errorf("respelled: %q, %d rows", term, n)
	}
	// Expiry: off past expires_at; a newer record extends it.
	if n, err := ExpireKeywords(ctx, c.db, now.Add(72*time.Hour)); err != nil || n != 1 {
		t.Fatalf("expired %d, %v", n, err)
	}
	if _, on := row(""); on {
		t.Error("an expired term is still on")
	}
	ext := proto.Clone(re).(*analysisv1.DiscoveredKeyword)
	ext.Version, ext.ExpiresAt = 3, timestamppb.New(now.Add(30*24*time.Hour))
	if err := in.Handle(ctx, dkRecord(t, id, ext)); err != nil {
		t.Fatal(err)
	}
	if _, on := row(""); !on {
		t.Error("an extended term stayed off")
	}
	pin := proto.Clone(ext).(*analysisv1.DiscoveredKeyword)
	pin.Version, pin.Pinned, pin.ExpiresAt = 4, true, timestamppb.New(now.Add(-time.Hour))
	if err := in.Handle(ctx, dkRecord(t, id, pin)); err != nil {
		t.Fatal(err)
	}
	if n, _ := ExpireKeywords(ctx, c.db, now.Add(365*24*time.Hour)); n != 0 {
		t.Error("a pinned term expired")
	}
	// The best score is searched first.
	low := &analysisv1.DiscoveredKeyword{KeywordId: "g:en:lowterm", Spelling: "lowterm", Language: "en", Group: "g", Score: 0.1, Version: 1}
	if err := in.Handle(ctx, dkRecord(t, low.KeywordId, low)); err != nil {
		t.Fatal(err)
	}
	c.d.Cfg.TT.Discovery.Enabled = true
	c.d.Cfg.TT.Discovery.Sources = map[string]bool{SourceSearch: true}
	if err := c.d.SeedTargets(ctx, []string{SourceSearch}, true); err != nil {
		t.Fatal(err)
	}
	var first string
	if err := c.db.QueryRow(ctx, `SELECT t.name FROM discovery_targets t JOIN discovery_keywords k ON t.key = k.id::text
		WHERE t.source = 'search' AND k.source = 'discovered' ORDER BY t.next_read_at LIMIT 1`).Scan(&first); err != nil || first != "brandxdeals" {
		t.Errorf("first discovered term searched: %q, %v", first, err)
	}
	// A tombstone removes it.
	if err := in.Handle(ctx, dkRecord(t, id, nil)); err != nil {
		t.Fatal(err)
	}
	if term, _ := row(""); term != "" {
		t.Errorf("after a tombstone: %q", term)
	}
}
