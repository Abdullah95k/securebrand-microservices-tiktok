-- One-off (2026-12-25): makes the year's metrics walk due for accounts that
-- have posts whose comment read was never finished. The next check of each
-- becomes that walk: it reads the post list back a year and only the
-- comments not read yet. Changes account_schedule.walks alone; running it
-- again is harmless. Prints how many accounts it changed.
WITH a AS (
    UPDATE tt.account_schedule s SET walks = s.walks - '31536000'
    WHERE s.enabled AND s.admitted_at IS NOT NULL AND s.walks ? '31536000' AND EXISTS (
        SELECT 1 FROM tt.posts p
        WHERE p.user_id = s.user_id AND p.comment_count > 0 AND p.status = 'visible'
          AND NOT coalesce(p.comments_disabled, false) AND p.comments_state IN ('none', 'partial')
          AND p.created_at > now() - interval '365 days')
    RETURNING 1)
SELECT count(*) AS accounts_due_again FROM a;
