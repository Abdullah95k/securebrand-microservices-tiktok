package stage

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"

	"github.com/jackc/pgx/v5"

	tkstaskv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tks/task/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/session"
)

// knownUsername is an account whose page can give an identity its values
// when the task's own account has no page to load: an account asked for by
// secUid and never read, or one whose stored username is no longer its own.
// One of the canary's accounts (tt.canary.accounts: public and active, in
// every pod's configuration), else any active monitored account; "" for
// none.
func (d *Deps) knownUsername(ctx context.Context) string {
	if as := d.Cfg.TT.Canary.Accounts; len(as) > 0 {
		return as[rand.IntN(len(as))]
	}
	if d.DB == nil {
		return ""
	}
	var name string
	err := d.DB.QueryRow(ctx, `SELECT a.username FROM account_schedule s JOIN accounts a ON a.user_id = s.user_id
		WHERE s.enabled AND s.admitted_at IS NOT NULL AND a.status = 'active' AND a.username IS NOT NULL
		LIMIT 1`).Scan(&name)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		slog.Warn("account: no page to bootstrap on", "err", err)
	}
	return name
}

// borrow gives an identity its page values from a known account's page. The
// page is not the task's account's: whatever it answers says nothing about
// that account, so a failure is only ever retried. stop ends the task with
// out.
func (d *Deps) borrow(ctx context.Context, t *tkstaskv1.Task, id *session.Identity, cursor string, c map[string]int64) (out Outcome, stop bool) {
	if id.Bootstrapped() {
		return Outcome{}, false
	}
	name := d.knownUsername(ctx)
	if name == "" {
		return retry(t, cursor, "5m", "no known account's page to bootstrap on: set tt.canary.accounts", c), true
	}
	pl, err := d.Loader.Bootstrap(ctx, id, profileURL(id, name))
	if errors.Is(err, session.ErrPaced) || errors.Is(err, session.ErrExitPaused) {
		return pacedRetry(t, cursor, err, c), true
	}
	d.observeLoad(id, pl, err, t.Lane)
	c["requests"]++
	c["borrowed_pages"]++
	if pl != nil {
		c["wire_bytes"] += pl.Bytes
	}
	if err != nil {
		if pl != nil && pl.Class != detect.OK {
			return classOutcome(t, pl.Class, pl.Reason, cursor, c), true
		}
		c["transport_errors"]++
		return retry(t, cursor, "30s", "bootstrap: "+err.Error(), c), true
	}
	return Outcome{}, false
}

// referer is the page a list call comes from: the account's own, or, while
// its username is not known, the known page a browser would have been on.
func (d *Deps) referer(ctx context.Context, id *session.Identity, username string) string {
	if username == "" {
		username = d.knownUsername(ctx)
	}
	return profileURL(id, username)
}
