package content

import (
	"strconv"
	"strings"
	"sync"
)

// Erased accounts (owner D-098): schema tt keeps an erased account's posts
// and comments under a stand-in user id (negative, internal/tt/erasure),
// and the contract carries the erasure's replacement ID in its place
// ("tt:account:erased:<random>"). RegisterErased tells the mapping which
// replacement a stand-in is; the erasure applier and the persister's
// rewrite register every entry before they map a record that uses it.
var erased sync.Map // int64 stand-in -> string replacement ID

// RegisterErased records the replacement ID of a stand-in user id.
func RegisterErased(standIn int64, replacementID string) {
	if standIn < 0 && replacementID != "" {
		erased.Store(standIn, replacementID)
	}
}

// accountNative is an account's native ID as the contract carries it: the
// user id, or for a stand-in its replacement's native part
// ("erased:<random>"). A stand-in nobody registered maps to "erased:" and
// its number, which the contract's checks accept and which names no one.
func accountNative(n int64) string {
	if n < 0 {
		if r, ok := erased.Load(n); ok {
			return strings.TrimPrefix(r.(string), Platform+":account:")
		}
		return "erased:" + strconv.FormatInt(-n, 10)
	}
	return strconv.FormatInt(n, 10)
}
