package accounts

import (
	"context"
	"strings"
	"testing"
)

// The important mark of a list's accounts: set and taken away on those on
// the schedule, whatever they were registered by, and nothing else of them
// changed; the others are only counted, and no error names an account.
func TestMarkImportant(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := f.db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO accounts (user_id, sec_uid, username, author_key) VALUES (7, 'MS4wLjABAAAAseven', 'seven', '\x01')`)
	exec(`INSERT INTO account_usernames VALUES (7, 'seven', now(), now())`)
	exec(`INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, origin) VALUES
		('sec:MS4wLjABAAAAseven', 7, 9900, now(), 'discovery'), ('u:plain', NULL, 3600, now(), 'discovery'), ('u:other', NULL, 9900, now(), 'owner')`)
	lines, err := Parse(strings.NewReader("@Seven\nplain\n\nnobody_here\nnot a name!\n@plain\n"))
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		on   bool
		want Marked
		left int64
	}{
		{true, Marked{Changed: 2, Already: 1, NotScheduled: 1, BadLines: 1}, 2},
		{true, Marked{Already: 3, NotScheduled: 1, BadLines: 1}, 2},
		{false, Marked{Changed: 2, Already: 1, NotScheduled: 1, BadLines: 1}, 0},
	} {
		got, err := MarkImportant(ctx, f.db, lines, step.on)
		if err != nil || got != step.want {
			t.Errorf("on %v: %+v (%v), want %+v", step.on, got, err, step.want)
		}
		if n := f.one(t, `SELECT count(*) FROM account_schedule WHERE important`); n != step.left {
			t.Errorf("on %v: %d marked, want %d", step.on, n, step.left)
		}
	}
	if n := f.one(t, `SELECT count(*) FROM account_schedule WHERE (origin, interval_seconds) IN (('discovery', 9900), ('discovery', 3600), ('owner', 9900))`); n != 3 {
		t.Errorf("%d schedules as they were, want all 3", n)
	}
	exec(`ALTER TABLE account_schedule RENAME COLUMN important TO gone`)
	if _, err := MarkImportant(ctx, f.db, lines, true); err == nil || strings.Contains(strings.ToLower(err.Error()), "seven") {
		t.Errorf("error %v, want one that names nobody", err)
	}
}
