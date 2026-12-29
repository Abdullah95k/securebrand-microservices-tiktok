package scheduler

import "testing"

// A walk stands for its metrics walk only when it read the list to an end
// and left no posts of a mass removal unchecked.
func TestListRead(t *testing.T) {
	for _, tc := range []struct {
		c    map[string]int64
		want bool
	}{
		{map[string]int64{"lists_age": 1}, true},
		{map[string]int64{"pages_fetched": 3}, false},
		{map[string]int64{"lists_age": 1, "vanish_left": 4}, false},
	} {
		if got := listRead(tc.c); got != tc.want {
			t.Errorf("%v: %v, want %v", tc.c, got, tc.want)
		}
	}
}
