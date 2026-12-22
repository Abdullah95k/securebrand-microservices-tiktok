package hot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	registryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/registry/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

const (
	update = registryv1.Action_ACTION_UPDATE
	hotT   = registryv1.Tier_TIER_HOT
	noTier = registryv1.Tier_TIER_UNSPECIFIED
)

func request(a registryv1.Action, tier registryv1.Tier, acc *contentv1.AccountRef) *registryv1.AccountRequest {
	return &registryv1.AccountRequest{Platform: "tt", Action: a, Tier: tier, Account: acc}
}

func byID(id int64) *contentv1.AccountRef {
	return &contentv1.AccountRef{Id: fmt.Sprintf("tt:account:%d", id), Platform: "tt"}
}

func newDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	db, err := ttstore.Open(ctx, testenv.EmptyPostgres(t), 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := ttstore.MigrateUp(ctx, db); err != nil {
		t.Fatal(err)
	}
	// Accounts 1 to 4 on the schedule, all next checked in two hours; 5 is
	// stored but not scheduled. Every name is made up.
	for i := 1; i <= 5; i++ {
		if _, err := db.Exec(ctx, `INSERT INTO accounts (user_id, sec_uid, username, author_key) VALUES ($1::bigint, 'SEC'||$1::bigint, 'brand'||$1::bigint, '\x01')`, i); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO account_usernames VALUES ($1::bigint, 'brand'||$1::bigint, now(), now())`, i); err != nil {
			t.Fatal(err)
		}
		if i == 5 {
			continue
		}
		if _, err := db.Exec(ctx, `INSERT INTO account_schedule (account_ref, user_id, interval_seconds, next_run_at, admitted_at)
			VALUES ('u:brand'||$1::bigint, $1::bigint, 9900, now() + interval '2 hours', now())`, i); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// Requests find the account by id, secUid or username; the daily repeat
// changes nothing; an unknown account adds nothing; other actions and other
// platforms are passed over.
func TestInbox(t *testing.T) {
	db := newDB(t)
	ctx := context.Background()
	in := &Inbox{DB: db}
	for i, c := range []struct {
		r    *registryv1.AccountRequest
		want string
	}{
		{request(update, hotT, byID(1)), Asked},
		{request(update, hotT, byID(1)), Unchanged},
		{request(update, hotT, &contentv1.AccountRef{AltIds: map[string]string{"sec_uid": "SEC2"}}), Asked},
		{request(update, hotT, &contentv1.AccountRef{Handle: "Brand3"}), Asked},
		{request(update, noTier, byID(3)), Normal},
		{request(update, noTier, byID(3)), Unchanged},
		{request(update, registryv1.Tier_TIER_WARM, byID(4)), Unchanged},
		{request(update, hotT, byID(5)), Unknown},
		{request(update, hotT, byID(99)), Unknown},
		{request(update, hotT, &contentv1.AccountRef{Handle: "nobody"}), Unknown},
		{request(registryv1.Action_ACTION_PAUSE, hotT, byID(4)), Other},
		{request(update, hotT, &contentv1.AccountRef{}), Invalid},
	} {
		got, err := in.apply(ctx, c.r)
		if err != nil || got != c.want {
			t.Errorf("request %d: %s (%v), want %s", i, got, err, c.want)
		}
	}
	other := request(update, hotT, byID(4))
	other.Platform = "ig"
	b, _ := proto.Marshal(other)
	for _, v := range [][]byte{b, nil, {0xff}} {
		if err := in.Handle(ctx, &kgo.Record{Value: v}); err != nil {
			t.Error(err)
		}
	}
	var asked, rows int
	if err := db.QueryRow(ctx, `SELECT count(hot_requested_at), count(*) FROM account_schedule`).Scan(&asked, &rows); err != nil || asked != 2 || rows != 4 {
		t.Errorf("%d asked of %d scheduled (%v), want 2 of 4", asked, rows, err)
	}
}

// The cap takes the first asked; the rest wait on the normal schedule and
// step in when one leaves. An account turning HOT is checked within an
// interval; a repeated tick moves nothing; its own interval is kept.
func TestCap(t *testing.T) {
	db := newDB(t)
	ctx := context.Background()
	in := &Inbox{DB: db}
	for _, id := range []int64{2, 1, 3} {
		if _, err := in.apply(ctx, request(update, hotT, byID(id))); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	a := &Assigner{DB: db, Max: 2, Interval: 45 * time.Minute, Now: func() time.Time { return now }}
	state := func() string {
		t.Helper()
		if err := a.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		var s string
		if err := db.QueryRow(ctx, `SELECT string_agg(user_id::text, ',' ORDER BY user_id) FROM account_schedule WHERE hot`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	nexts := func() (s string) {
		if err := db.QueryRow(ctx, `SELECT string_agg(next_run_at::text||interval_seconds::text, ',' ORDER BY user_id) FROM account_schedule`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	if got := state(); got != "1,2" {
		t.Fatalf("HOT %s, want the first two asked, 1 and 2", got)
	}
	var soon, own int
	if err := db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE hot AND next_run_at <= $1::timestamptz + interval '45 minutes'),
		count(*) FILTER (WHERE interval_seconds = 9900) FROM account_schedule`, now).Scan(&soon, &own); err != nil || soon != 2 || own != 4 {
		t.Errorf("%d checked within the interval, %d with their own interval (%v), want 2 and 4", soon, own, err)
	}
	before := nexts()
	for _, id := range []int64{2, 1, 3} { // the daily repeat
		_, _ = in.apply(ctx, request(update, hotT, byID(id)))
	}
	if got := state(); got != "1,2" || nexts() != before {
		t.Errorf("a repeat changed the schedule: HOT %s", got)
	}
	if _, err := in.apply(ctx, request(update, noTier, byID(2))); err != nil {
		t.Fatal(err)
	}
	if got := state(); got != "1,3" {
		t.Errorf("after 2 left, HOT %s, want 1 and 3", got)
	}
	// A disabled schedule takes no place.
	if _, err := db.Exec(ctx, `UPDATE account_schedule SET enabled = false WHERE user_id = 1`); err != nil {
		t.Fatal(err)
	}
	if got := state(); got != "3" {
		t.Errorf("with 1 disabled, HOT %s, want 3", got)
	}
}

// What a failed request returns (the consumer logs it) and everything
// logged on the way name no account.
func TestNamesNoAccount(t *testing.T) {
	db := newDB(t)
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(old)
	in := &Inbox{DB: db}
	b, _ := proto.Marshal(request(update, hotT, &contentv1.AccountRef{Handle: "secretbrand"}))
	if err := in.Handle(context.Background(), &kgo.Record{Value: b}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(context.Background(), `ALTER TABLE account_schedule RENAME TO gone`); err != nil {
		t.Fatal(err)
	}
	err := in.Handle(context.Background(), &kgo.Record{Value: b})
	if err == nil || strings.Contains(err.Error()+log.String(), "secretbrand") {
		t.Errorf("error %v, log %q", err, log.String())
	}
	if e := quiet(fmt.Errorf("resolve u:secretbrand: %w", errors.New("x"))); strings.Contains(e.Error(), "secretbrand") {
		t.Error(e)
	}
}
