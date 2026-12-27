package scheduler

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/store"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// The owner's counts-only queries (deploy/sql/progress.sql) run on the
// schema as it is, and none of them returns an account's handle.
func TestProgressQueries(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.exec(t, `INSERT INTO accounts (user_id, sec_uid, username, author_key, status) VALUES (73, 'SEC73', 'unchecked', '\x01', 'active')`)
	e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, created_at)
		VALUES ('u:unchecked', 73, 9900, now(), now() - interval '9 hours', now() - interval '9 hours'),
		       ('u:waiting', NULL, 9900, now(), NULL, now() - interval '20 hours')`) // not admitted yet: not unchecked
	e.exec(t, `INSERT INTO jobs (job_id, kind, lane, mode, account_ref, user_id, params, status, error, counters, created_at, finished_at)
		VALUES (gen_random_uuid(), 'scheduled', 2, 'incremental', 'u:unchecked', 73, '{}', 'partial',
			'{"message": "stalled with pending tasks", "pending_tasks": 3}', '{"posts": 1}', now() - interval '8 hours', now()),
		(gen_random_uuid(), 'scheduled', 2, 'incremental', 'u:unchecked', 73, '{}', 'failed',
			'{"message": "account u:unchecked: refused"}', '{}', now() - interval '7 hours', now())`)
	// Another account's new post, stored 100 minutes after it was posted; a
	// check 40 minutes after it did not find it.
	if _, err := ttstore.EnsurePartitions(ctx, e.db, time.Now().UTC(),
		store.PartitionWindow{MonthsBack: 1, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	e.exec(t, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at, last_success_at)
		VALUES ('id:74', 74, 9900, now(), now(), now())`)
	e.exec(t, `INSERT INTO jobs (job_id, kind, lane, mode, account_ref, user_id, params, status, created_at, finished_at)
		VALUES (gen_random_uuid(), 'scheduled', 2, 'incremental', 'id:74', 74, '{}', 'completed', now() - interval '60 minutes', now() - interval '59 minutes')`)
	e.exec(t, `INSERT INTO posts (post_id, user_id, kind, created_at, status, content_hash, first_seen_at, last_seen_at, stored_at, first_mode)
		VALUES (5, 74, 'video', now() - interval '100 minutes', 'visible', '\x01', now(), now(), now(), 'incremental')`)
	raw, err := os.ReadFile("../../../deploy/sql/progress.sql")
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for l := range strings.Lines(string(raw)) {
		if !strings.HasPrefix(l, "--") {
			lines = append(lines, l)
		}
	}
	var last []string
	n, missed := 0, false
	for q := range strings.SplitSeq(strings.Join(lines, ""), ";") {
		if strings.TrimSpace(q) == "" {
			continue
		}
		n++
		last = nil
		rows, err := e.db.Query(ctx, `SELECT to_jsonb(x)::text FROM (`+q+`) x`)
		if err != nil {
			t.Fatalf("query %d: %v", n, err)
		}
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(s, "unchecked:") || strings.Contains(s, "u:unchecked") || strings.Contains(s, "SEC73") {
				t.Errorf("query %d names the account: %s", n, s)
			}
			last = append(last, s)
			missed = missed || strings.Contains(s, `"4: 90 to 120"`) && strings.Contains(s, `"missed_before": 1`) && strings.Contains(s, `"missed_age_most": 40`)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("query %d: %v", n, err)
		}
	}
	if !missed {
		t.Error("the post an earlier check missed is not counted")
	}
	if n < 10 || len(last) != 2 || !strings.Contains(last[0], `"other"`) || !strings.Contains(last[1], "stalled with pending tasks") {
		t.Errorf("%d queries; the unchecked account's jobs: %v", n, last)
	}
}
