package erasure

import (
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// target is one erased account as raw answers name it.
type target struct {
	id        string // the user id's digits
	secs      []string
	handles   []string
	nicknames []string
	entry     Entry
}

func newTarget(userID int64, refs []string, e Entry) *target {
	t := &target{id: strconv.FormatInt(userID, 10), entry: e}
	for _, r := range refs {
		how, v, _ := strings.Cut(r, ":")
		if v == "" {
			continue
		}
		switch how {
		case "sec":
			t.secs = append(t.secs, v)
		case "u":
			t.handles = append(t.handles, v)
		case "nick":
			t.nicknames = append(t.nicknames, v)
		}
	}
	return t
}

func set(ks ...string) map[string]bool {
	m := map[string]bool{}
	for _, k := range ks {
		m[k] = true
	}
	return m
}

var (
	// Text people wrote: it stays as written, except under a share key,
	// where TikTok writes it.
	writtenKeys = set("desc", "text", "signature", "title", "hashtagname", "hashtag_name", "keyword", "description",
		"name", "caption", "stickertext", "subtitle", "challengename")
	shareKeys  = set("share_info", "shareinfo", "sharemeta", "share_meta", "seo", "metaparams")
	handleKeys = set("uniqueid", "unique_id", "useruniqueid", "author_unique_id", "username", "user_name", "author",
		"handle", "reply_to_username", "account")
	secKeys  = set("secuid", "sec_uid", "secid", "sec_id")
	nickKeys = set("nickname", "nick_name", "authorname", "author_name", "ownernickname", "reply_to_nickname")
	// The key an account's own object has its id under, and those by which
	// another object (a post, a mention) names an account.
	selfKeys  = set("id", "uid")
	ownerKeys = set("authorid", "author_id", "author_user_id", "userid", "user_id", "creator_uid", "reply_to_userid")
	musicKeys = set("title", "album", "authorname", "author_name", "author")
)

// cut returns the line without the account: its own objects keep only
// their ids, which become the stand-in's (and the replacement ID for
// handles, secUids and in links), and what else describes it goes. Text
// people wrote stays. nil: the line can't be cleaned (a page without its
// document, or a name left in a field not known) and must go.
func (t *target) cut(line []byte) (out []byte, changed bool) {
	v, err := decodeJSON(line)
	root, ok := v.(map[string]any)
	if err != nil || !ok {
		return nil, true
	}
	page, isPage := root["text"].(string)
	delete(root, "text")
	var doc any
	if isPage {
		// Only a page's document can be cleaned: the markup around it names
		// the account too.
		if m := rehydration.FindStringSubmatch(page); m != nil {
			doc, _ = decodeJSON([]byte(m[1]))
		}
		if doc == nil {
			return nil, true
		}
	}
	w := &cutter{target: *t}
	w.learn(root)
	w.learn(doc)
	root, _ = w.walk(root, "", false).(map[string]any)
	doc = w.walk(doc, "", false)
	if w.left(root, "", false) || w.left(doc, "", false) {
		return nil, true
	}
	if isPage {
		if !w.changed && !w.left(rehydration.ReplaceAllString(page, ""), "", true) {
			return line, false
		}
		// Escaped: it sits in a <script>.
		b, err := json.Marshal(doc)
		if err != nil {
			return nil, true
		}
		root["text"] = `<!DOCTYPE html><html><body><script id="__UNIVERSAL_DATA_FOR_REHYDRATION__" type="application/json">` +
			string(b) + `</script></body></html>`
	} else if !w.changed {
		return line, false
	}
	b, err := encodeJSON(root)
	if err != nil {
		return nil, true
	}
	return b, true
}

var rehydration = regexp.MustCompile(`(?s)<script[^>]*\bid="__UNIVERSAL_DATA_FOR_REHYDRATION__"[^>]*>(.*?)</script>`)

func decodeJSON(b []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, io.ErrUnexpectedEOF
	}
	return v, nil
}

func encodeJSON(v any) ([]byte, error) {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	err := e.Encode(v) // ends with a newline, as a line does
	return b.Bytes(), err
}

// nested decodes a string that holds a JSON object or list.
func nested(s string) (any, bool) {
	if len(s) < 2 || s[0] != '{' && s[0] != '[' {
		return nil, false
	}
	v, err := decodeJSON([]byte(s))
	return v, err == nil
}

type cutter struct {
	target
	changed bool
}

func scalar(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case json.Number:
		return v.String()
	}
	return ""
}

// self reports whether m is an object of the account itself: by its id, or
// by secUid or handle when it has no id.
func (w *cutter) self(m map[string]any) bool {
	named, profile := false, false
	for k, v := range m {
		k, s := strings.ToLower(k), scalar(v)
		profile = profile || nickKeys[k] || strings.HasPrefix(k, "avatar")
		switch {
		case s == "":
		case selfKeys[k]:
			if s == w.id {
				return true
			}
			if s != "0" {
				return false // another account's, even with its old handle
			}
		case secKeys[k] && slices.Contains(w.secs, s), handleKeys[k] && k != "author" && w.isHandle(s):
			named = true
		}
	}
	// A mention or a post naming the account is no object of its own.
	for k := range m {
		if ownerKeys[strings.ToLower(k)] {
			return false
		}
	}
	// Nor is a reply that names it, or a call's parameters.
	return named && profile
}

func (w *cutter) isHandle(s string) bool { return slices.Contains(w.handles, strings.ToLower(s)) }

// learn adds the handles, secUids and nicknames the line's own objects of
// the account carry, and forgets a handle that is another account's now.
func (w *cutter) learn(v any) {
	switch v := v.(type) {
	case map[string]any:
		self, id := w.self(v), ""
		for k, x := range v {
			if selfKeys[strings.ToLower(k)] {
				id = scalar(x)
			}
		}
		for k, x := range v {
			k, s := strings.ToLower(k), scalar(x)
			switch {
			case s == "":
			case self && secKeys[k] && !slices.Contains(w.secs, s):
				w.secs = append(w.secs, s)
			case self && handleKeys[k] && !w.isHandle(s):
				w.handles = append(w.handles, strings.ToLower(s))
			case self && nickKeys[k] && !slices.Contains(w.nicknames, s):
				w.nicknames = append(w.nicknames, s)
			case !self && id != "" && id != "0" && (k == "uniqueid" || k == "unique_id") && w.isHandle(s):
				w.handles = slices.DeleteFunc(slices.Clone(w.handles), func(h string) bool { return h == strings.ToLower(s) })
			}
		}
		for _, x := range v {
			w.learn(x)
		}
	case []any:
		for _, x := range v {
			w.learn(x)
		}
	case string:
		if n, ok := nested(v); ok {
			w.learn(n)
		}
	}
}

func (w *cutter) walk(v any, key string, share bool) any {
	switch v := v.(type) {
	case map[string]any:
		return w.object(v, share)
	case []any:
		for i := range v {
			v[i] = w.walk(v[i], key, share)
		}
	case json.Number:
		if w.id != "" && v.String() == w.id {
			w.changed = true
			return json.Number(strconv.FormatInt(w.entry.StandIn, 10))
		}
	case string:
		if n, ok := nested(v); ok {
			was := w.changed
			w.changed = false
			n = w.walk(n, key, share)
			if w.changed {
				if b, err := encodeJSON(n); err == nil {
					return strings.TrimSuffix(string(b), "\n")
				}
			}
			w.changed = was
			return v
		}
		if s := w.text(v, key, share); s != v {
			w.changed = true
			return s
		}
	}
	return v
}

// drop removes the keys of m that del names.
func (w *cutter) drop(m map[string]any, del func(k string) bool) {
	for k := range m {
		if del(strings.ToLower(k)) {
			delete(m, k)
			w.changed = true
		}
	}
}

func (w *cutter) object(m map[string]any, share bool) any {
	if w.self(m) {
		w.drop(m, func(k string) bool { return !selfKeys[k] && !secKeys[k] && !handleKeys[k] })
	}
	music := false
	for k, x := range m {
		lk, s := strings.ToLower(k), scalar(x)
		child, _ := x.(map[string]any)
		switch {
		case child != nil && w.self(child) && lk == "user":
			// The profile's counts, and the title TikTok gives a comment.
			w.drop(m, func(k string) bool { return k == "stats" || k == "statsv2" || shareKeys[k] })
		case child != nil && w.self(child) && lk == "author":
			w.drop(m, func(k string) bool { return k == "authorstats" || k == "authorstatsv2" || shareKeys[k] })
		case ownerKeys[lk] && w.id != "" && s == w.id:
			w.drop(m, func(k string) bool { return nickKeys[k] || strings.HasPrefix(k, "avatar") })
		case (lk == "authorname" || lk == "author_name" || lk == "author") && s != "" &&
			(slices.Contains(w.nicknames, s) || w.isHandle(s)):
			music = m["original"] != false
		}
	}
	if music {
		// An original sound is named after its maker.
		w.drop(m, func(k string) bool { return musicKeys[k] || strings.HasPrefix(k, "cover") })
	}
	for k, x := range m {
		lk := strings.ToLower(k)
		m[k] = w.walk(x, lk, share || shareKeys[lk])
	}
	return m
}

func digit(r rune) bool { return r >= '0' && r <= '9' }
func handleRune(r rune) bool {
	return digit(r) || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '_' || r == '.'
}
func letter(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }

// text cleans one string that is not a JSON document.
func (w *cutter) text(s, key string, share bool) string {
	if writtenKeys[key] && !share {
		return s
	}
	rep := w.entry.ReplacementID
	if w.id != "" {
		if s == w.id {
			return strconv.FormatInt(w.entry.StandIn, 10)
		}
		s = swap(s, w.id, rep, digit)
	}
	if handleKeys[key] && w.isHandle(s) {
		return rep
	}
	for _, x := range w.secs {
		s = strings.ReplaceAll(s, x, rep)
	}
	for _, h := range w.handles {
		s = swap(s, "@"+h, "@"+rep, handleRune)
		if s == "u:"+h {
			s = "u:" + rep
		}
	}
	if writtenKeys[key] || share {
		for _, n := range w.nicknames {
			if swap(s, n, "", letter) != s {
				return ""
			}
		}
	}
	return s
}

// left reports whether the account is still named outside the text people
// wrote. Another person's equal nickname is theirs.
func (w *cutter) left(v any, key string, share bool) bool {
	switch v := v.(type) {
	case map[string]any:
		for k, x := range v {
			lk := strings.ToLower(k)
			if w.left(k, "", false) || w.left(x, lk, share || shareKeys[lk]) {
				return true
			}
		}
	case []any:
		for _, x := range v {
			if w.left(x, key, share) {
				return true
			}
		}
	case json.Number:
		return w.id != "" && v.String() == w.id
	case string:
		if n, ok := nested(v); ok {
			return w.left(n, key, share)
		}
		if writtenKeys[key] && !share {
			return false
		}
		if w.isHandle(v) && !nickKeys[key] || w.text(v, key, share) != v {
			return true
		}
		if !nickKeys[key] {
			for _, n := range w.nicknames {
				if swap(v, n, "", letter) != v {
					return true
				}
			}
		}
	}
	return false
}

// swap replaces old in s where no character of the same kind is beside it.
func swap(s, old, repl string, same func(rune) bool) string {
	if old == "" || !strings.Contains(s, old) {
		return s
	}
	var b strings.Builder
	last := 0
	for from := 0; from < len(s); {
		i := strings.Index(s[from:], old)
		if i < 0 {
			break
		}
		i += from
		end := i + len(old)
		before, _ := utf8.DecodeLastRuneInString(s[:i])
		after, _ := utf8.DecodeRuneInString(s[end:])
		if i > 0 && same(before) || end < len(s) && same(after) {
			from = i + 1
			continue
		}
		b.WriteString(s[last:i])
		b.WriteString(repl)
		last, from = end, end
	}
	b.WriteString(s[last:])
	return b.String()
}

var (
	atHandle  = regexp.MustCompile(`@([A-Za-z0-9_.]{2,30})`)
	secUIDish = regexp.MustCompile(`[A-Za-z0-9_-]{40,}`)
	numbers   = regexp.MustCompile(`[0-9]{4,19}`)
)

// named collects how a line may name accounts: "id:<digits>",
// "sec:<secUid>" and "u:<handle>".
func named(v any, key string, out map[string]bool) {
	switch v := v.(type) {
	case map[string]any:
		for k, x := range v {
			named(x, strings.ToLower(k), out)
		}
	case []any:
		for _, x := range v {
			named(x, key, out)
		}
	case json.Number:
		out["id:"+v.String()] = true
	case string:
		if n, ok := nested(v); ok {
			named(n, key, out)
			return
		}
		if m := rehydration.FindStringSubmatch(v); m != nil {
			if n, err := decodeJSON([]byte(m[1])); err == nil {
				named(n, key, out)
			}
		}
		for _, n := range numbers.FindAllString(v, -1) {
			out["id:"+n] = true
		}
		for _, m := range atHandle.FindAllStringSubmatch(v, -1) {
			out["u:"+strings.ToLower(strings.TrimRight(m[1], "."))] = true
		}
		for _, x := range secUIDish.FindAllString(v, -1) {
			out["sec:"+x] = true
		}
		switch {
		case secKeys[key]:
			out["sec:"+v] = true
		case handleKeys[key]:
			out["u:"+strings.ToLower(v)] = true
		case strings.HasPrefix(v, "u:"), strings.HasPrefix(v, "sec:"):
			out[v] = true
		}
	}
}
