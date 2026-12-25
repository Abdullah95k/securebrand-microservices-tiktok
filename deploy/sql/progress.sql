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
CROSS JOIN LATERAL (SELECT count(*) AS n FROM tt.jobs o WHERE o.account_ref = s.account_ref AND o.lane = 1
    AND o.status IN ('running', 'finalizing')) r
WHERE s.enabled AND s.admitted_at IS NOT NULL AND coalesce(a.status, 'active') = 'active'
  AND coalesce(s.last_success_at, s.created_at) < now() - interval '6 hours'
GROUP BY 1 ORDER BY 2 DESC;

-- 2. Jobs still open, by lane (0 on demand, 1 checks, 2 backfills and walks).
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

-- 4. Comments first stored, by hour, for the last 12 hours.
SELECT date_trunc('hour', first_seen_at) AS hour, count(*) AS comments
FROM tt.comments WHERE first_seen_at > now() - interval '12 hours' GROUP BY 1 ORDER BY 1;
