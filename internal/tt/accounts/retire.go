package accounts

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// RetireOptions are RetireUnfound's.
type RetireOptions struct {
	// Checks is how many checks in a row must have found no such account,
	// MinAge how long ago the first of them was at least.
	Checks int
	MinAge time.Duration
	// Record, when set, gets the accounts found before anything changes; its
	// error stops the change.
	Record func([]Unfound) error
	Apply  bool
	Now    time.Time
}

// Unfound is a registered account TikTok never showed.
type Unfound struct {
	Ref    string    // the schedule's reference: u:<username> or sec:<secUid>
	Since  time.Time // the first check that found nobody
	Checks int       // checks in a row that found nobody
}

// unfound are the monitored accounts never found: without a user id or a
// stored account behind the reference, whose last checks all said that
// there is no such account, or that it is banned or not available. Failures
// of tks's own leave inactive_since empty and a job without these counters.
const unfound = `FROM account_schedule s JOIN jobs j ON j.job_id = s.last_job_id
	WHERE s.enabled AND s.user_id IS NULL AND s.consecutive_failures >= $1 AND s.inactive_since <= $2
	  AND j.status = 'failed'
	  AND (coalesce((j.counters->>'accounts_unavailable')::bigint, 0) > 0 OR coalesce((j.counters->>'accounts_banned')::bigint, 0) > 0)
	  AND NOT EXISTS (SELECT 1 FROM accounts a WHERE s.account_ref = 'sec:' || a.sec_uid)
	  AND NOT EXISTS (SELECT 1 FROM account_usernames u WHERE lower(u.username) = lower(substr(s.account_ref, 3)) AND s.account_ref LIKE 'u:%')`

// RetireUnfound lists the accounts never found and, with Apply, switches
// their checks off. Nothing is deleted: the schedule row, its registrations
// and labels stay, and registering the account again switches it back on.
func RetireUnfound(ctx context.Context, db *pgxpool.Pool, o RetireOptions) ([]Unfound, error) {
	if o.Checks < 1 || o.MinAge < 0 {
		return nil, fmt.Errorf("retire: at least one check, and an age that is not negative")
	}
	if o.Now.IsZero() {
		o.Now = time.Now()
	}
	var out []Unfound
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT s.account_ref, s.inactive_since, s.consecutive_failures `+unfound+`
			ORDER BY s.account_ref FOR UPDATE OF s`, o.Checks, o.Now.Add(-o.MinAge))
		if err != nil {
			return err
		}
		if out, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Unfound]); err != nil {
			return err
		}
		if o.Record != nil {
			if err := o.Record(out); err != nil {
				return err
			}
		}
		if !o.Apply || len(out) == 0 {
			return nil
		}
		refs := make([]string, len(out))
		for i, u := range out {
			refs[i] = u.Ref
		}
		_, err = tx.Exec(ctx, `UPDATE account_schedule SET enabled = false WHERE account_ref = ANY($1)`, refs)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("retire: %w", err)
	}
	return out, nil
}
