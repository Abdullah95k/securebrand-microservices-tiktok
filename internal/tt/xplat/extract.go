// Package xplat finds accounts on other platforms in what tks reads from
// TikTok (bios, bio links, captions) and hands them to their collectors as
// discovery.candidate.v1 (owner D-027, 2026-12-20: cross-platform
// discovery). It reads only text TikTok already served: no request to any
// other platform is made here.
package xplat

import (
	"net/url"
	"regexp"
	"strings"
)

// Platform codes (the contract's registry/platforms.yaml): the active
// collectors' and the reserved ones, so a found account is never lost.
const (
	Facebook  = "fb"
	Instagram = "ig"
	YouTube   = "yt"
	X         = "x"
	Telegram  = "tg"
	Threads   = "th"
	Snapchat  = "sc"
	LinkedIn  = "li"
)

// Ref is an account on another platform.
type Ref struct {
	Platform string
	// Key identifies the account within its platform: the handle in lower
	// case, else "id:<n>", "channel:<id>", "company:<name>" or "path:<path>".
	Key string
	// Handle is the account's handle as written, when the link or text
	// names one.
	Handle string
	// URL is the link as found, or the account's canonical link when the
	// text named only a handle.
	URL string
}

// linkRE finds links to the platforms tks hands off, with or without a
// scheme or www.
var linkRE = regexp.MustCompile(`(?i)(?:https?://)?(?:[a-z0-9-]+\.)?(?:facebook\.com|fb\.com|fb\.me|instagram\.com|instagr\.am|youtube\.com|youtu\.be|twitter\.com|x\.com|t\.me|telegram\.me|threads\.net|threads\.com|snapchat\.com|linkedin\.com)/[^\s<>"'()\[\]{}|,]+`)

// handleRE finds a handle named after a platform's name or sign in text:
// "IG: @name", "insta name", "snap 👻 name", "تلي @name". Plain "x" is too
// common a word, so X needs "twitter" or "تويتر". The name must start a
// word and be set apart from the handle ("big shop" and "instagrammer"
// name no Instagram account).
var handleRE = regexp.MustCompile(`(?i)(?:^|[^\p{L}\p{N}_])(instagram|insta|ig|انستغرام|انستقرام|انستا|snapchat|snap|👻|سناب|telegram|tg|تلغرام|تليجرام|تلكرام|تلي|twitter|تويتر|youtube|يوتيوب|threads|ثريدز|facebook|fb|فيسبوك|فيس)(?:\s*[:：\-–—=>➡️⬅️👉👈]+\s*@?|\s+@?|\s*@)([A-Za-z0-9._]{2,30})`)

var platformWords = map[string]string{
	"instagram": Instagram, "insta": Instagram, "ig": Instagram, "انستغرام": Instagram, "انستقرام": Instagram, "انستا": Instagram,
	"snapchat": Snapchat, "snap": Snapchat, "👻": Snapchat, "سناب": Snapchat,
	"telegram": Telegram, "tg": Telegram, "تلغرام": Telegram, "تليجرام": Telegram, "تلكرام": Telegram, "تلي": Telegram,
	"twitter": X, "تويتر": X,
	"youtube": YouTube, "يوتيوب": YouTube,
	"threads": Threads, "ثريدز": Threads,
	"facebook": Facebook, "fb": Facebook, "فيسبوك": Facebook, "فيس": Facebook,
}

// Handles each platform allows (as far as a link or text needs to tell).
var handleOK = map[string]*regexp.Regexp{
	Facebook:  regexp.MustCompile(`^[A-Za-z0-9.]{5,50}$`),
	Instagram: regexp.MustCompile(`^[A-Za-z0-9._]{1,30}$`),
	YouTube:   regexp.MustCompile(`^[A-Za-z0-9._-]{3,30}$`),
	X:         regexp.MustCompile(`^[A-Za-z0-9_]{1,15}$`),
	Telegram:  regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{4,31}$`),
	Threads:   regexp.MustCompile(`^[A-Za-z0-9._]{1,30}$`),
	Snapchat:  regexp.MustCompile(`^[A-Za-z][A-Za-z0-9._-]{2,14}$`),
	LinkedIn:  regexp.MustCompile(`^[A-Za-z0-9-]{3,100}$`),
}

// Paths that are a platform's own pages, never an account.
var reserved = map[string]map[string]bool{
	Facebook: set("profile.php", "pages", "groups", "share", "sharer", "sharer.php", "watch", "events", "story.php",
		"permalink.php", "photo", "photo.php", "photos", "reel", "reels", "videos", "login", "help", "policies", "hashtag",
		"marketplace", "gaming", "live", "people", "dialog", "plugins", "l.php", "home.php", "media", "stories"),
	Instagram: set("p", "reel", "reels", "stories", "explore", "tv", "accounts", "direct", "about", "legal", "s", "web"),
	YouTube:   set("watch", "shorts", "results", "feed", "playlist", "embed", "live", "redirect", "hashtag", "premium"),
	X:         set("home", "i", "intent", "share", "search", "hashtag", "explore", "login", "settings", "messages", "notifications", "tos", "privacy"),
	Telegram:  set("joinchat", "share", "addstickers", "addemoji", "proxy", "socks", "iv", "c", "login", "setlanguage"),
	Threads:   set("t", "login", "search"),
	Snapchat:  set("discover", "spotlight", "lens", "unlock", "download", "t"),
	LinkedIn:  set(),
}

func set(ss ...string) map[string]bool {
	m := make(map[string]bool, len(ss))
	for _, s := range ss {
		m[s] = true
	}
	return m
}

// Find returns the other platforms' accounts the texts name, each once, in
// the order found. own is the TikTok account's own username: "tiktok.com"
// links are not handed off, and a handle equal to own after a platform word
// still counts (people reuse their handle).
func Find(texts ...string) []Ref {
	var out []Ref
	seen := map[string]bool{}
	add := func(r Ref, ok bool) {
		if !ok || seen[r.Platform+"|"+r.Key] {
			return
		}
		seen[r.Platform+"|"+r.Key] = true
		out = append(out, r)
	}
	for _, t := range texts {
		for _, m := range linkRE.FindAllString(t, -1) {
			add(FromLink(m))
		}
		// Handles after a platform's name, outside the links already read.
		rest := linkRE.ReplaceAllString(t, " ")
		for _, m := range handleRE.FindAllStringSubmatch(rest, -1) {
			p := platformWords[strings.ToLower(m[1])]
			if p == "" {
				continue
			}
			add(fromHandle(p, strings.TrimRight(m[2], "._")))
		}
	}
	return out
}

// FromLink reads one link; ok is false when it names no account.
func FromLink(link string) (Ref, bool) {
	raw := strings.TrimRight(link, ".,;:!?…")
	s := raw
	if !strings.Contains(s, "://") {
		s = "https://" + s
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return Ref{}, false
	}
	host := strings.ToLower(strings.TrimPrefix(u.Hostname(), "www."))
	host = strings.TrimPrefix(strings.TrimPrefix(host, "m."), "mobile.")
	segs := splitPath(u.Path)
	r := Ref{URL: raw}
	switch {
	case host == "fb.me" || host == "fb.com" || strings.HasSuffix(host, "facebook.com"):
		r.Platform = Facebook
		if len(segs) == 0 {
			return Ref{}, false
		}
		first := strings.ToLower(segs[0])
		switch {
		case first == "profile.php" || first == "people":
			id := u.Query().Get("id")
			if first == "people" && len(segs) >= 3 {
				id = segs[2]
			}
			if !digits(id) {
				return Ref{}, false
			}
			r.Key = "id:" + id
			return r, true
		case first == "pages" && len(segs) >= 3 && digits(segs[len(segs)-1]):
			r.Key = "id:" + segs[len(segs)-1]
			return r, true
		case first == "share" || first == "groups":
			// A share link hides its target, a group is not an account: kept
			// by path so the Facebook collector can resolve it.
			if len(segs) < 2 {
				return Ref{}, false
			}
			r.Key = "path:" + strings.ToLower(strings.Join(segs, "/"))
			return r, true
		}
		return handleRef(r, segs[0])
	case host == "instagram.com" || host == "instagr.am":
		r.Platform = Instagram
		if len(segs) == 0 {
			return Ref{}, false
		}
		return handleRef(r, segs[0])
	case host == "youtube.com" || host == "youtu.be":
		r.Platform = YouTube
		if host == "youtu.be" || len(segs) == 0 {
			return Ref{}, false // a video, not a channel
		}
		switch first := strings.ToLower(segs[0]); {
		case strings.HasPrefix(segs[0], "@"):
			return handleRef(r, segs[0][1:])
		case first == "channel" && len(segs) >= 2:
			r.Key = "channel:" + segs[1]
			return r, true
		case (first == "c" || first == "user") && len(segs) >= 2:
			return handleRef(r, segs[1])
		}
		return Ref{}, false
	case host == "twitter.com" || host == "x.com":
		r.Platform = X
		if len(segs) == 0 {
			return Ref{}, false
		}
		return handleRef(r, segs[0])
	case host == "t.me" || host == "telegram.me":
		r.Platform = Telegram
		if len(segs) == 0 || strings.HasPrefix(segs[0], "+") {
			return Ref{}, false // an invitation, not a public name
		}
		if segs[0] == "s" && len(segs) >= 2 {
			return handleRef(r, segs[1])
		}
		return handleRef(r, segs[0])
	case host == "threads.net" || host == "threads.com":
		r.Platform = Threads
		if len(segs) == 0 || !strings.HasPrefix(segs[0], "@") {
			return Ref{}, false
		}
		return handleRef(r, segs[0][1:])
	case host == "snapchat.com":
		r.Platform = Snapchat
		switch {
		case len(segs) >= 2 && strings.EqualFold(segs[0], "add"):
			return handleRef(r, segs[1])
		case len(segs) >= 1 && strings.HasPrefix(segs[0], "@"):
			return handleRef(r, segs[0][1:])
		}
		return Ref{}, false
	case host == "linkedin.com":
		r.Platform = LinkedIn
		if len(segs) < 2 {
			return Ref{}, false
		}
		switch strings.ToLower(segs[0]) {
		case "in":
			return handleRef(r, segs[1])
		case "company", "school":
			if !handleOK[LinkedIn].MatchString(segs[1]) {
				return Ref{}, false
			}
			r.Key = "company:" + strings.ToLower(segs[1])
			return r, true
		}
	}
	return Ref{}, false
}

func handleRef(r Ref, h string) (Ref, bool) {
	h = strings.TrimSuffix(h, "/")
	if reserved[r.Platform][strings.ToLower(h)] || !handleOK[r.Platform].MatchString(h) {
		return Ref{}, false
	}
	r.Handle, r.Key = h, strings.ToLower(h)
	return r, true
}

func fromHandle(p, h string) (Ref, bool) {
	r, ok := handleRef(Ref{Platform: p}, h)
	if !ok {
		return Ref{}, false
	}
	r.URL = CanonicalURL(p, r.Handle)
	return r, true
}

// CanonicalURL is an account's link from its handle.
func CanonicalURL(platform, handle string) string {
	switch platform {
	case Facebook:
		return "https://www.facebook.com/" + handle
	case Instagram:
		return "https://www.instagram.com/" + handle + "/"
	case YouTube:
		return "https://www.youtube.com/@" + handle
	case X:
		return "https://x.com/" + handle
	case Telegram:
		return "https://t.me/" + handle
	case Threads:
		return "https://www.threads.net/@" + handle
	case Snapchat:
		return "https://www.snapchat.com/add/" + handle
	case LinkedIn:
		return "https://www.linkedin.com/in/" + handle
	}
	return ""
}

func splitPath(p string) []string {
	var out []string
	for _, s := range strings.Split(p, "/") {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func digits(s string) bool {
	if s == "" || len(s) > 20 {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
