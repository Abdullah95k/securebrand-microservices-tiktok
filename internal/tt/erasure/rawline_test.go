package erasure

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// people collects the accounts an answer describes: id -> refs.
func people(v any, out map[string][]string) {
	switch v := v.(type) {
	case map[string]any:
		id := scalar(v["uid"])
		if id == "" {
			id = scalar(v["id"])
		}
		var refs []string
		for k, how := range map[string]string{"uniqueId": "u:", "unique_id": "u:", "secUid": "sec:", "sec_uid": "sec:", "nickname": "nick:"} {
			if s := scalar(v[k]); s != "" {
				if how == "u:" {
					s = strings.ToLower(s)
				}
				refs = append(refs, how+s)
			}
		}
		if id != "" && len(refs) >= 2 {
			out[id] = refs
		}
		for _, x := range v {
			people(x, out)
		}
	case []any:
		for _, x := range v {
			people(x, out)
		}
	}
}

// content collects the posts' and comments' ids and texts.
func contentOf(v any, out *[]string) {
	switch v := v.(type) {
	case map[string]any:
		for _, k := range []string{"desc", "text", "cid"} {
			if s := scalar(v[k]); s != "" && v["acl"] == nil {
				*out = append(*out, k+s)
			}
		}
		for k, x := range v {
			if !shareKeys[strings.ToLower(k)] {
				contentOf(x, out)
			}
		}
	case []any:
		for _, x := range v {
			contentOf(x, out)
		}
	}
}

// Every account of every recorded answer can be cut out of it: nothing
// names it any more, every text and comment stays, and a second pass
// changes nothing.
func TestCutRecordedAnswers(t *testing.T) {
	files, _ := filepath.Glob("../../../testdata/tt/*/*/response.*")
	if len(files) == 0 {
		t.Fatal("no recorded answers")
	}
	e := NewEntry([]byte("s"), "tt:account:erased:0d9f4c2a")
	cuts := 0
	for _, f := range files {
		b, err := os.ReadFile(f) //nolint:gosec // the repository's fixtures
		if err != nil {
			t.Fatal(err)
		}
		line := map[string]any{"query": "q"}
		doc := b
		if strings.HasSuffix(f, ".html") {
			line["text"] = string(b)
			m := rehydration.FindSubmatch(b)
			if m == nil {
				continue
			}
			doc = m[1]
		} else {
			line["body"] = json.RawMessage(b)
		}
		v, err := decodeJSON(doc)
		if err != nil {
			continue
		}
		in, _ := json.Marshal(line)
		who := map[string][]string{}
		people(v, who)
		var before []string
		contentOf(v, &before)
		slices.Sort(before)
		for id, refs := range who {
			tg := &target{id: id, entry: e}
			full := newTarget(1, refs, e)
			tg.secs, tg.handles, tg.nicknames = full.secs, full.handles, full.nicknames
			out, changed := tg.cut(in)
			if out == nil || !changed {
				t.Errorf("%s: an account was not cut (deleted %v)", f, out == nil)
				continue
			}
			cuts++
			for _, s := range append(append([]string{id}, tg.secs...), tg.handles...) {
				if strings.Contains(string(out), s) {
					i := strings.Index(string(out), s)
					t.Errorf("%s: still named near %.120s", f, out[max(0, i-60):])
				}
			}
			if _, again := tg.cut(out); again {
				t.Errorf("%s: a second pass changed it", f)
			}
			after := out
			if strings.HasSuffix(f, ".html") {
				o, _ := decodeJSON(out)
				after = []byte(rehydration.FindStringSubmatch(o.(map[string]any)["text"].(string))[1])
			}
			av, err := decodeJSON(after)
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasSuffix(f, ".json") {
				av = av.(map[string]any)["body"]
			}
			var kept []string
			contentOf(av, &kept)
			slices.Sort(kept)
			if !slices.Equal(before, kept) {
				t.Errorf("%s: %d texts and comments before, %d after", f, len(before), len(kept))
			}
		}
	}
	t.Logf("%d cuts in %d answers", cuts, len(files))
	if cuts == 0 {
		t.Error("no account was cut")
	}
}

// What cleaning does field by field, on made-up answers.
func TestCut(t *testing.T) {
	e := Entry{ReplacementID: "tt:account:erased:x", StandIn: -9}
	tg := newTarget(7001, []string{"id:7001", "sec:SECSUB", "u:music", "nick:Ali"}, e)
	for name, c := range map[string]struct{ in, want string }{
		"another's equal nickname stays": {`{"body":{"a":{"uid":"1","nickname":"Ali"},"b":{"userId":"7001"}}}`,
			`{"body":{"a":{"nickname":"Ali","uid":"1"},"b":{"userId":"-9"}}}`},
		"an original sound":           {`{"body":{"m":{"id":"5","original":true,"authorName":"Ali","title":"sound - Ali","coverThumb":"c","duration":3}}}`, `{"body":{"m":{"duration":3,"id":"5","original":true}}}`},
		"a licensed sound":            {`{"body":{"u":7001,"m":{"id":"5","original":false,"authorName":"Ali"}}}`, `{"body":{"m":{"authorName":"Ali","id":"5","original":false},"u":-9}}`},
		"a share title":               {`{"body":{"shareMeta":{"title":"Ali (@music) on TikTok"}}}`, `{"body":{"shareMeta":{"title":""}}}`},
		"JSON inside a string":        {`{"body":{"x":"{\"uid\":\"7001\",\"nickname\":\"Ali\"}"}}`, `{"body":{"x":"{\"uid\":\"-9\"}"}}`},
		"a link":                      {`{"body":{"url":"https://x/@music/video/5?u=7001&s=SECSUB"}}`, `{"body":{"url":"https://x/@tt:account:erased:x/video/5?u=tt:account:erased:x&s=tt:account:erased:x"}}`},
		"a name in an unknown field":  {`{"body":{"odd":"by Ali","u":7001}}`, ""},
		"a key that is a name":        {`{"body":{"7001":{"n":1}}}`, ""},
		"a page without its document": {`{"text":"<html>@music</html>"}`, ""},
	} {
		out, _ := tg.cut([]byte(c.in))
		if got := strings.TrimSuffix(string(out), "\n"); got != c.want {
			t.Errorf("%s: %s, want %s", name, got, c.want)
		}
	}
}
