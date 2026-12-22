package parse

import (
	"testing"

	"github.com/tidwall/gjson"

	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
)

// A sound's cover belongs to its maker: the post's author only when the
// sound is an original under their name.
func TestSoundCoverAccount(t *testing.T) {
	author := `{"id":"7","uniqueId":"maker","nickname":"The Maker"}`
	for name, c := range map[string]struct {
		music string
		want  int64
	}{
		"their own":         {`{"id":"5","original":true,"authorName":"The Maker","coverLarge":"https://x/c"}`, 7},
		"under the handle":  {`{"id":"5","original":true,"authorName":"maker","coverLarge":"https://x/c"}`, 7},
		"another's":         {`{"id":"5","original":true,"authorName":"Someone","coverLarge":"https://x/c"}`, 0},
		"licensed":          {`{"id":"5","original":false,"authorName":"The Maker","coverLarge":"https://x/c"}`, 0},
		"no word on either": {`{"id":"5","coverLarge":"https://x/c"}`, 0},
	} {
		var b PostBundle
		music(gjson.Parse(c.music), gjson.Parse(author), Options{}, mediaCtx{userID: 7, postID: 9}, &b, Dropped{})
		if len(b.Media) != 1 || b.Media[0].Kind != ttv1.MediaKind_MEDIA_KIND_MUSIC_COVER || b.Media[0].UserId != c.want {
			t.Errorf("%s: %v, want account %d", name, b.Media, c.want)
		}
	}
}
