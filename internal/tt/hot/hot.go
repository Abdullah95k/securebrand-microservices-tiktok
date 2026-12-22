// Package hot gives the accounts clients watch a faster schedule (owner
// D-088: checked hourly, alerts within 60 minutes of posting). The
// platform asks for it on registry.account_request.v1 with TIER_HOT; the
// leader puts the first tt.hot.max_accounts of them on tt.hot's interval
// and comment windows, and TIER_UNSPECIFIED puts one back.
//
// Which accounts clients watch is confidential: nothing here logs an
// account, a reference or an error that could quote one. Counts only.
package hot

import (
	"context"
	"errors"
	"strconv"
	"time"

	registryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/registry/v1"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/accounts"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/dispatch"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/task"
)

// Topic is the platform's account requests; Group tks's consumer group.
const (
	Topic = content.TopicAccountRequest
	Group = "tks-tt-account-requests"
)

// Outcomes of a request (tks_account_requests_total).
const (
	Asked     = "hot"       // HOT asked for the first time
	Normal    = "normal"    // back to the normal schedule
	Unchanged = "unchanged" // the account already was as asked (the daily repeat)
	Unknown   = "unknown"   // not on tks's schedule: passed over, nothing added
	Other     = "other_action"
	Invalid   = "invalid"
)

// Inbox applies the account requests for TikTok.
type Inbox struct{ DB *pgxpool.Pool }

// Handle is the consumer's handler for one record.
func (in *Inbox) Handle(ctx context.Context, rec *kgo.Record) error {
	var r registryv1.AccountRequest
	if rec.Value == nil {
		return nil
	}
	if proto.Unmarshal(rec.Value, &r) != nil {
		metrics.AccountRequests.WithLabelValues(Invalid).Inc()
		return nil // never retried
	}
	if r.GetPlatform() != content.Platform {
		return nil // another collector's
	}
	outcome, err := in.apply(ctx, &r)
	if err != nil {
		return quiet(err)
	}
	metrics.AccountRequests.WithLabelValues(outcome).Inc()
	return nil
}

// apply sets an account's HOT mark. Only ACTION_UPDATE is acted on; every
// tier but HOT means the normal schedule, which is all tks has beside it.
func (in *Inbox) apply(ctx context.Context, r *registryv1.AccountRequest) (string, error) {
	if r.GetAction() != registryv1.Action_ACTION_UPDATE {
		return Other, nil
	}
	ref, ok := reference(r)
	if !ok {
		return Invalid, nil
	}
	acc, known, err := dispatch.Resolve(ctx, in.DB, ref)
	if err != nil {
		return "", err
	}
	var userID int64
	if known {
		userID = acc.UserID
	}
	row, ok, err := accounts.ScheduleRef(ctx, in.DB, ref, userID)
	if err != nil {
		return "", err
	}
	if !ok {
		return Unknown, nil
	}
	sql, outcome := `UPDATE account_schedule SET hot_requested_at = NULL, hot = false
		WHERE account_ref = $1 AND hot_requested_at IS NOT NULL`, Normal
	if r.GetTier() == registryv1.Tier_TIER_HOT {
		sql, outcome = `UPDATE account_schedule SET hot_requested_at = now()
			WHERE account_ref = $1 AND hot_requested_at IS NULL`, Asked
	}
	tag, err := in.DB.Exec(ctx, sql, row)
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() == 0 {
		return Unchanged, nil
	}
	return outcome, nil
}

// reference is the request's account as tks's own reference: by user id,
// else by secUid, else by username.
func reference(r *registryv1.AccountRequest) (string, bool) {
	a := r.GetAccount()
	native := a.GetNativeId()
	if native == "" {
		if p := content.ID("account", ""); len(a.GetId()) > len(p) && a.GetId()[:len(p)] == p {
			native = a.GetId()[len(p):]
		}
	}
	if id, err := strconv.ParseInt(native, 10, 64); err == nil && id > 0 {
		return "id:" + strconv.FormatInt(id, 10), true
	}
	in := ""
	switch {
	case a.GetAltIds()["sec_uid"] != "":
		in = "sec:" + a.GetAltIds()["sec_uid"]
	case a.GetHandle() != "":
		in = a.GetHandle()
	default:
		return "", false
	}
	ref, err := task.NormalizeRef(in)
	return ref, err == nil
}

// quiet drops an error's text, which can quote the account (the consumer
// logs what a handler returns); a database error keeps its SQLSTATE.
func quiet(err error) error {
	var pg *pgconn.PgError
	switch {
	case errors.As(err, &pg):
		return errors.New("account request: database error " + pg.Code)
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	return errors.New("account request: not applied")
}

// Assigner decides, on the leader, which of the asked accounts are HOT:
// the first Max by when HOT was asked. The rest keep the normal schedule
// until one leaves or the cap is raised.
type Assigner struct {
	DB *pgxpool.Pool
	// Max is tt.hot.max_accounts, Interval tt.hot.interval.
	Max      int
	Interval time.Duration
	Now      func() time.Time
}

// Tick applies the cap and publishes tks_hot_accounts. An account that
// turns HOT gets its next check within one interval, spread at random.
func (a *Assigner) Tick(ctx context.Context) error {
	now := time.Now()
	if a.Now != nil {
		now = a.Now()
	}
	if _, err := a.DB.Exec(ctx, `
		WITH r AS (
			SELECT account_ref, enabled AND row_number() OVER (PARTITION BY enabled ORDER BY hot_requested_at, account_ref) <= $1 AS want
			FROM account_schedule WHERE hot_requested_at IS NOT NULL
		)
		UPDATE account_schedule s SET hot = r.want, next_run_at = CASE WHEN r.want
			THEN least(s.next_run_at, $2::timestamptz + make_interval(secs => random() * $3::float8)) ELSE s.next_run_at END
		FROM r WHERE s.account_ref = r.account_ref AND s.hot <> r.want`, a.Max, now, a.Interval.Seconds()); err != nil {
		return quiet(err)
	}
	var active, over float64
	if err := a.DB.QueryRow(ctx, `SELECT count(*) FILTER (WHERE hot), count(*) FILTER (WHERE NOT hot)
		FROM account_schedule WHERE hot_requested_at IS NOT NULL AND enabled`).Scan(&active, &over); err != nil {
		return quiet(err)
	}
	metrics.HotAccounts.WithLabelValues("active").Set(active)
	metrics.HotAccounts.WithLabelValues("over_cap").Set(over)
	return nil
}
