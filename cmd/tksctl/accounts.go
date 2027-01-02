package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/app"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/ratelimit"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/accounts"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

// accountsImport runs `tksctl accounts import` (docs/tiktok/
// discovery-plan.md §6; runbook docs/runbooks/tks-import.md):
//
//	accounts import FILE --client NAME [--label L]... [--dry-run]
//	accounts import FILE --client NAME --disable-missing [--confirm] [--force]
//	accounts import --report BATCH --client NAME [--problems]
//
// FILE holds one account a line (username, @username, profile or video
// link, secUid, id:<user id>) or a CSV with an account column. Running it
// again is safe: lines done already come back "already monitored".
// --disable-missing removes the client's other registrations: without
// --confirm it only shows what it would remove.
func accountsImport(ctx context.Context, cfg *config.Config, args []string) (any, error) {
	file := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		file, args = args[0], args[1:]
	}
	fs := flag.NewFlagSet("accounts import", flag.ExitOnError)
	client := fs.String("client", "", "the API client the accounts are registered to (tksctl apikey create --name)")
	var labels multiFlag
	fs.Var(&labels, "label", "label every account (repeatable, or comma-separated)")
	dry := fs.Bool("dry-run", false, "report what the import would do and change nothing")
	disable := fs.Bool("disable-missing", false, "remove the client's registrations of accounts not in the file (data stays)")
	confirm := fs.Bool("confirm", false, "with --disable-missing: apply it (without, only the dry run is shown)")
	force := fs.Bool("force", false, "with --disable-missing: allow removing more than 10 % of the list")
	report := fs.String("report", "", "list an earlier import's accounts and what tks found since (its batch id)")
	problems := fs.Bool("problems", false, "with --report: only accounts that turned out private, inactive or missing")
	_ = fs.Parse(args)
	if file == "" && fs.NArg() > 0 {
		file = fs.Arg(0)
	}
	if *client == "" {
		return nil, errors.New("--client is required: the API client the accounts belong to")
	}
	db, err := ttstore.OpenConfig(ctx, cfg.Postgres, 4)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	cid, err := clientByName(ctx, db, *client)
	if err != nil {
		return nil, err
	}
	if *report != "" {
		batch, err := uuid.Parse(*report)
		if err != nil {
			return nil, fmt.Errorf("--report: %w", err)
		}
		out, err := accounts.BatchReport(ctx, db, cid, false, batch, *problems, time.Now())
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errors.New("no import of this client has this batch id")
		}
		return map[string]any{"batch": batch, "accounts": out}, err
	}
	if file == "" {
		return nil, errors.New("give the file to import (or --report BATCH)")
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	lines, err := accounts.Parse(f)
	if err != nil {
		return nil, err
	}
	o := accounts.ImportOptions{ClientID: cid, Labels: labels, DryRun: *dry || (*disable && !*confirm), DisableMissing: *disable,
		Force: *force, Budget: budgetState(ctx, cfg)}
	rep, err := accounts.Import(ctx, db, cfg, lines, o)
	if rep != nil && *disable && !*confirm && !*dry {
		fmt.Fprintln(os.Stderr, "tksctl: this was the dry run of --disable-missing: nothing changed; add --confirm to apply it")
	}
	return rep, err
}

// accountsImportant runs `tksctl accounts important FILE [--off]`: it marks
// FILE's accounts (one a line, as an import's) that are on the schedule as
// important, so that they are always followed fully (tt.light), or takes
// the mark away. Counts only: the list is confidential.
func accountsImportant(ctx context.Context, cfg *config.Config, args []string) (any, error) {
	file := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		file, args = args[0], args[1:]
	}
	fs := flag.NewFlagSet("accounts important", flag.ExitOnError)
	off := fs.Bool("off", false, "take the mark away")
	_ = fs.Parse(args)
	if file == "" && fs.NArg() > 0 {
		file = fs.Arg(0)
	}
	if file == "" {
		return nil, errors.New("give the file with the accounts, one a line")
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	lines, err := accounts.Parse(f)
	if err != nil {
		return nil, errors.New("the file can't be read as a list of accounts")
	}
	db, err := ttstore.OpenConfig(ctx, cfg.Postgres, 2)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return accounts.MarkImportant(ctx, db, lines, !*off)
}

// accountsRetireUnfound runs `tksctl accounts retire-unfound` (runbook
// docs/runbooks/tks-import.md#names-never-found):
//
//	accounts retire-unfound [--checks 3] [--min-age 72h] [--list FILE] [--apply]
//
// It counts the monitored accounts TikTok never showed, and switches their
// checks off with --apply. The names go to FILE alone (a new file, readable
// by its owner), never to the output, which ends up in logs.
func accountsRetireUnfound(ctx context.Context, cfg *config.Config, args []string) (any, error) {
	fs := flag.NewFlagSet("accounts retire-unfound", flag.ExitOnError)
	checks := fs.Int("checks", 3, "how many checks in a row must have found no such account")
	age := fs.Duration("min-age", 72*time.Hour, "how long ago the first of them was, at least")
	list := fs.String("list", "", "write the accounts to this new file (CSV: account, not found since, checks)")
	apply := fs.Bool("apply", false, "switch their checks off (without, they are only counted)")
	_ = fs.Parse(args)
	db, err := ttstore.OpenConfig(ctx, cfg.Postgres, 2)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	o := accounts.RetireOptions{Checks: *checks, MinAge: *age, Apply: *apply, Now: time.Now()}
	if *list != "" {
		o.Record = func(found []accounts.Unfound) error { return writeUnfound(*list, found) }
	}
	found, err := accounts.RetireUnfound(ctx, db, o)
	if err != nil {
		return nil, err
	}
	off := 0
	if *apply {
		off = len(found)
	}
	return map[string]any{"unfound": len(found), "switched_off": off, "applied": *apply}, nil
}

func writeUnfound(path string, found []accounts.Unfound) (err error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // the operator's own file
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	w := csv.NewWriter(f)
	_ = w.Write([]string{"account", "not_found_since", "checks"})
	for _, u := range found {
		_ = w.Write([]string{strings.TrimPrefix(u.Ref, "u:"), u.Since.UTC().Format(time.RFC3339), strconv.Itoa(u.Checks)})
	}
	w.Flush()
	return w.Error()
}

// clientByName finds a live API client by name.
func clientByName(ctx context.Context, db *pgxpool.Pool, name string) (uuid.UUID, error) {
	rows, err := db.Query(ctx, `SELECT id FROM api_clients WHERE name = $1 AND revoked_at IS NULL`, name)
	if err != nil {
		return uuid.Nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	switch {
	case err != nil:
		return uuid.Nil, err
	case len(ids) == 0:
		return uuid.Nil, fmt.Errorf("no live API client is named %q (tksctl apikey create --name %s)", name, name)
	case len(ids) > 1:
		return uuid.Nil, fmt.Errorf("%d live API clients are named %q: revoke the extra keys", len(ids), name)
	}
	return ids[0], nil
}

// budgetState reads the budget controller's last state from Valkey, for
// the estimated finish; nil without a request budget or Valkey.
func budgetState(ctx context.Context, cfg *config.Config) *ratelimit.BudgetState {
	b := cfg.Scheduler.Budget
	if !b.Enabled || b.RequestsPerDay <= 0 || cfg.Redis.Addr == "" {
		return nil
	}
	rdb, err := app.OpenRedis(ctx, cfg)
	if err != nil {
		return nil
	}
	defer func() { _ = rdb.Close() }()
	st, err := ratelimit.LoadBudgetState(ctx, rdb, cfg.Kafka.TopicPrefix)
	if err != nil {
		return nil
	}
	return &st
}

// multiFlag is a repeatable, comma-separable string flag.
type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }

func (m *multiFlag) Set(v string) error {
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			*m = append(*m, s)
		}
	}
	return nil
}
