-- Counts only, no account, id or text: is comment reading going on, and why
-- are accounts unchecked? Read-only; run as the reader role.

-- 1. Active accounts without a successful check for 6 hours, by their last
--    job. checks_running: how many of an account's checks are still open
--    (three is the most; then no new one starts).
SELECT coalesce(j.kind || '/' || j.mode || '/' || j.status, 'no job') AS last_job, count(*) AS accounts,
       count(*) FILTER (WHERE s.last_success_at IS NULL) AS never_succeeded,
       count(*) FILTER (WHERE s.consecutive_failures > 0) AS failing, max(r.n) AS checks_running,
       max(round(extract(epoch FROM now() - s.last_run_at) / 3600, 1)) AS hours_since_last_start
FROM tt.account_schedule s
LEFT JOIN tt.accounts a ON a.user_id = s.user_id
LEFT JOIN tt.jobs j ON j.job_id = s.last_job_id
CROSS JOIN LATERAL (SELECT count(*) AS n FROM tt.jobs o WHERE o.account_ref = s.account_ref AND o.lane = 2
    AND o.status IN ('running', 'finalizing')) r
WHERE s.enabled AND s.admitted_at IS NOT NULL AND coalesce(a.status, 'active') = 'active'
  AND coalesce(s.last_success_at, s.created_at) < now() - interval '6 hours'
GROUP BY 1 ORDER BY 2 DESC;

-- 2. Jobs still open, by lane (1 on demand, 2 checks, 3 backfills and walks).
SELECT lane, mode, status, count(*) AS jobs, round(extract(epoch FROM now() - min(created_at)) / 3600, 1) AS oldest_hours
FROM tt.jobs WHERE status IN ('running', 'finalizing', 'cancelling') GROUP BY 1, 2, 3 ORDER BY 1, 2, 3;

-- 3. Monitored accounts' posts of the last year that have comments, and how
--    many of them have none stored yet.
SELECT count(*) AS posts_with_comments,
       count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM tt.comments c
           WHERE c.post_created_at = p.created_at AND c.post_id = p.post_id)) AS none_stored,
       sum(p.comment_count) AS comments_reported
FROM tt.posts p JOIN tt.account_schedule s ON s.user_id = p.user_id
WHERE s.enabled AND p.comment_count > 0 AND p.status = 'visible' AND NOT coalesce(p.comments_disabled, false)
  AND p.created_at > now() - interval '365 days';

-- 3b. The posts without a stored comment: never read (state none), or read
--    and nothing served (complete: TikTok counts comments it doesn't show),
--    by age. Under 30 days the daily walk reads them, older ones the weekly.
SELECT p.comments_state, CASE WHEN p.created_at > now() - interval '30 days' THEN 'under 30 days' ELSE 'older' END AS age,
       count(*) AS posts, count(*) FILTER (WHERE p.comment_count <= 3) AS with_1_to_3, sum(p.comment_count) AS comments_reported
FROM tt.posts p JOIN tt.account_schedule s ON s.user_id = p.user_id
WHERE s.enabled AND p.comment_count > 0 AND p.status = 'visible' AND NOT coalesce(p.comments_disabled, false)
  AND p.created_at > now() - interval '365 days'
  AND NOT EXISTS (SELECT 1 FROM tt.comments c WHERE c.post_created_at = p.created_at AND c.post_id = p.post_id)
GROUP BY 1, 2 ORDER BY 3 DESC;

-- 3c. When the metrics walks last ended (30 days: 2592000, a year: 31536000).
SELECT w.key AS walk_seconds, date_trunc('hour', w.value::timestamptz) AS ended, count(*) AS accounts
FROM tt.account_schedule s, jsonb_each_text(s.walks) w WHERE s.enabled GROUP BY 1, 2 ORDER BY 1, 2;

-- 3d. Jobs closed in the last two days, by how: "stalled" is the reaper's.
--     Any other error reads "other": its text may name an account.
SELECT lane, mode, status, CASE WHEN error IS NULL THEN '' WHEN error->>'message' IN ('stalled with pending tasks', 'job state lost')
           THEN error->>'message' ELSE 'other' END AS closed_because, count(*) AS jobs,
       sum((error->>'pending_tasks')::bigint) AS tasks_dropped
FROM tt.jobs WHERE finished_at > now() - interval '48 hours' GROUP BY 1, 2, 3, 4 ORDER BY 5 DESC;

-- 4. Comments first stored, by hour, for the last 12 hours.
SELECT date_trunc('hour', first_seen_at) AS hour, count(*) AS comments
FROM tt.comments WHERE first_seen_at > now() - interval '12 hours' GROUP BY 1 ORDER BY 1;

-- 5. Posts whose comments were read to TikTok's end in the last 6 hours, by
--    the count TikTok gives: how many have nine tenths of it stored, and
--    none. The comments are counted themselves (posts.comments_collected may
--    be hours old), deleted ones too; replies_expected is what TikTok says
--    the stored top-level comments have.
SELECT CASE WHEN p.comment_count < 10 THEN '1: under 10' WHEN p.comment_count < 100 THEN '2: 10 to 99' ELSE '3: 100 and more' END AS size,
       CASE WHEN p.created_at > now() - interval '30 days' THEN 'under 30 days' ELSE 'older' END AS age,
       count(*) AS posts, count(*) FILTER (WHERE x.top + x.replies >= 0.9 * p.comment_count) AS nine_tenths,
       count(*) FILTER (WHERE x.top + x.replies = 0) AS none_stored, sum(p.comment_count) AS comments_reported,
       sum(x.top + x.replies) AS stored, sum(x.top) AS top_level, sum(x.replies) AS replies, sum(x.expected) AS replies_expected,
       round(100.0 * sum(x.top + x.replies) / sum(p.comment_count)) AS percent
FROM tt.posts p JOIN tt.account_schedule s ON s.user_id = p.user_id
CROSS JOIN LATERAL (SELECT count(*) FILTER (WHERE c.depth = 0) AS top, count(*) FILTER (WHERE c.depth > 0) AS replies,
           coalesce(sum(c.reply_count) FILTER (WHERE c.depth = 0), 0) AS expected
    FROM tt.comments c WHERE c.post_created_at = p.created_at AND c.post_id = p.post_id) x
WHERE s.enabled AND p.comments_state = 'complete' AND p.comment_count > 0 AND p.comments_synced_at > now() - interval '6 hours'
GROUP BY 1, 2 ORDER BY 1, 2;

-- 6. The last five jobs of the (at most five) accounts longest without a
--    successful check, over 6 hours: numbered, not named. An error's text is
--    shown only where it is the reaper's own; others may name an account.
WITH u AS (
    SELECT s.*, row_number() OVER (ORDER BY coalesce(s.last_success_at, s.created_at)) AS n
    FROM tt.account_schedule s LEFT JOIN tt.accounts a ON a.user_id = s.user_id
    WHERE s.enabled AND coalesce(a.status, 'active') = 'active'
      AND coalesce(s.last_success_at, s.created_at) < now() - interval '6 hours'
    ORDER BY n LIMIT 5)
SELECT u.n AS account, u.admitted_at IS NOT NULL AS admitted,
       round(extract(epoch FROM now() - u.last_success_at) / 3600, 1) AS success_hours_ago, u.consecutive_failures AS failures,
       round(extract(epoch FROM u.next_run_at - now()) / 3600, 1) AS next_in_hours,
       j.kind, j.lane, j.mode, j.params->>'walk' AS walk, j.status,
       round(extract(epoch FROM now() - j.created_at) / 3600, 1) AS started_hours_ago,
       round(extract(epoch FROM j.finished_at - j.created_at) / 3600, 1) AS ran_hours,
       CASE WHEN j.error IS NULL THEN '' WHEN j.error->>'message' IN ('stalled with pending tasks', 'job state lost')
           THEN j.error->>'message' ELSE 'other' END AS error,
       j.error->>'pending_tasks' AS pending_tasks, j.counters
FROM u LEFT JOIN LATERAL (SELECT * FROM tt.jobs o WHERE o.account_ref = u.account_ref ORDER BY o.created_at DESC LIMIT 5) j ON true
ORDER BY u.n, j.created_at DESC;
