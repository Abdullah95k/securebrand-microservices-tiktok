package xplat

import (
	"reflect"
	"testing"
)

// Synthetic handles only (no real account in git).
func TestFind(t *testing.T) {
	for name, tc := range map[string]struct {
		texts []string
		want  []Ref
	}{
		"links of every platform": {
			texts: []string{"shop: https://www.instagram.com/demo.shop_1/?hl=en fb.com/DemoPage.1 youtube.com/@demo-chan " +
				"x.com/demo_x t.me/demo_tg1 threads.net/@demo.th snapchat.com/add/demosnap linkedin.com/in/demo-li"},
			want: []Ref{
				{Instagram, "demo.shop_1", "demo.shop_1", "https://www.instagram.com/demo.shop_1/?hl=en"},
				{Facebook, "demopage.1", "DemoPage.1", "fb.com/DemoPage.1"},
				{YouTube, "demo-chan", "demo-chan", "youtube.com/@demo-chan"},
				{X, "demo_x", "demo_x", "x.com/demo_x"},
				{Telegram, "demo_tg1", "demo_tg1", "t.me/demo_tg1"},
				{Threads, "demo.th", "demo.th", "threads.net/@demo.th"},
				{Snapchat, "demosnap", "demosnap", "snapchat.com/add/demosnap"},
				{LinkedIn, "demo-li", "demo-li", "linkedin.com/in/demo-li"},
			},
		},
		"ids, channels and paths": {
			texts: []string{"m.facebook.com/profile.php?id=100000000000001", "https://youtube.com/channel/UCdemo000000000000000000",
				"facebook.com/share/abc123", "linkedin.com/company/demo-co", "facebook.com/pages/Demo-Shop/123456789"},
			want: []Ref{
				{Facebook, "id:100000000000001", "", "m.facebook.com/profile.php?id=100000000000001"},
				{YouTube, "channel:UCdemo000000000000000000", "", "https://youtube.com/channel/UCdemo000000000000000000"},
				{Facebook, "path:share/abc123", "", "facebook.com/share/abc123"},
				{LinkedIn, "company:demo-co", "", "linkedin.com/company/demo-co"},
				{Facebook, "id:123456789", "", "facebook.com/pages/Demo-Shop/123456789"},
			},
		},
		"handles after a platform's name, Arabic too": {
			texts: []string{"IG: @demo_ig\nsnap 👻 demosnap2", "انستا @demo.insta تلي: demo_tele2 twitter @demotw"},
			want: []Ref{
				{Instagram, "demo_ig", "demo_ig", "https://www.instagram.com/demo_ig/"},
				{Snapchat, "demosnap2", "demosnap2", "https://www.snapchat.com/add/demosnap2"},
				{Instagram, "demo.insta", "demo.insta", "https://www.instagram.com/demo.insta/"},
				{Telegram, "demo_tele2", "demo_tele2", "https://t.me/demo_tele2"},
				{X, "demotw", "demotw", "https://x.com/demotw"},
			},
		},
		"not accounts": {
			texts: []string{"instagram.com/p/ABC123 youtu.be/xyz youtube.com/watch?v=1 t.me/+invite x.com/i/status/1 " +
				"facebook.com/watch facebook.com/groups snapchat.com/discover tiktok.com/@someone, x marks the spot",
				"a big shop, the fbi agent, settgs, صفيس, fbshop, instagrammer"},
		},
		"each once, a link before the same handle": {
			texts: []string{"instagram.com/demo_ig", "IG demo_ig", "INSTAGRAM.COM/Demo_IG/"},
			want:  []Ref{{Instagram, "demo_ig", "demo_ig", "instagram.com/demo_ig"}},
		},
	} {
		if got := Find(tc.texts...); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", name, got, tc.want)
		}
	}
}
