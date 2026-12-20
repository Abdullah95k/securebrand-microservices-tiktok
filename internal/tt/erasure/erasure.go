// Package erasure carries out the erasure of a person's personal data
// (owner D-098: "Yes but not delete the posts and their data just delete
// the personal information"; contracts v1.8.0, lifecycle.erasure.v1).
//
// For an erased TikTok account tks deletes what describes the person: the
// account's profile and its history (accounts, account_usernames,
// account_snapshots), the person record (people), their profile pictures
// (the files and rows, commenter avatars included), labels, sources and
// the discovery rows about the account. It keeps their posts, comments,
// replies, media and metrics with the text as written, and puts the
// request's replacement ID in the subject's place: in schema tt's bigint
// columns a stand-in id (negative, derived from the replacement ID), in
// author keys the stand-in's key, and on the contract topics the
// replacement ID itself. Affected records go out again with a higher
// version, and the subject's key is tombstoned on content.account.v1 and
// content.account_snapshot.v1.
//
// A suppression entry (tt.erasures, keyed by the subject's author key)
// stays: the persister and the media downloader give later records of the
// subject the same replacement and never store their personal fields
// again. Subject ids are never logged; only counts are.
package erasure

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
)

// Topic is the contract's erasure topic (compacted, keyed by the subject,
// kept for good); Group is tks's consumer group on it.
const (
	Topic = content.TopicErasure
	Group = "tks-erasure"
)

// Platform is TikTok's code: only records for it are tks's.
const Platform = "tt"

// Modes (tt.erasure.mode).
const (
	// ModeOff reads nothing.
	ModeOff = "off"
	// ModeRecord records each request and counts the rows it would
	// change, changing nothing (the first step in production).
	ModeRecord = "record"
	// ModeApply carries the requests out.
	ModeApply = "apply"
)

// ValidMode reports whether m is a mode tt.erasure.mode accepts.
func ValidMode(m string) bool { return m == ModeOff || m == ModeRecord || m == ModeApply }

// accountPrefix starts an account ID; erasedPrefix a replacement.
const (
	accountPrefix = Platform + ":account:"
	erasedPrefix  = accountPrefix + "erased:"
)

// SubjectUserID is the user id in an account ID ("tt:account:<user id>"),
// or false when the ID is not a TikTok account by user id.
func SubjectUserID(subjectID string) (int64, bool) {
	n, ok := strings.CutPrefix(subjectID, accountPrefix)
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseInt(n, 10, 64)
	if err != nil || id <= 0 {
		return 0, false
	}
	return id, true
}

// ValidReplacement reports whether r is a TikTok replacement ID
// ("tt:account:erased:<random>").
func ValidReplacement(r string) bool {
	rest, ok := strings.CutPrefix(r, erasedPrefix)
	return ok && rest != "" && !strings.ContainsAny(rest, " \t\n")
}

// StandIn is the negative id that takes an erased account's place in
// schema tt (a replacement ID is text, the columns bigint): from the
// replacement ID alone, so every pod and every replay agrees. Real user
// ids are positive, so a stand-in never names an account.
func StandIn(replacementID string) int64 {
	sum := sha256.Sum256([]byte("tks:erased:" + replacementID))
	return -1 - int64(binary.BigEndian.Uint64(sum[:8])>>1)
}

// Entry is one erased account as the persister and the downloader see it.
type Entry struct {
	ReplacementID string
	StandIn       int64
	// StandInKey is the stand-in's author key, which replaces the
	// subject's in comments, mentions, follows and media.
	StandInKey []byte
}

// NewEntry derives an entry from a replacement ID under tks's secret.
func NewEntry(secret []byte, replacementID string) Entry {
	s := StandIn(replacementID)
	return Entry{ReplacementID: replacementID, StandIn: s, StandInKey: emit.AuthorKey(secret, s)}
}

// NativeID is the replacement's native part, as an AccountRef carries it
// ("erased:<random>").
func NativeID(replacementID string) string {
	return strings.TrimPrefix(replacementID, accountPrefix)
}

// String never prints a subject: an entry holds only the replacement.
func (e Entry) String() string { return fmt.Sprintf("erasure(%s)", e.ReplacementID) }
