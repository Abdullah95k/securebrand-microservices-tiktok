package accounts

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/dispatch"
)

// Marked is what MarkImportant did, as counts only: whose accounts are
// marked is confidential.
type Marked struct {
	Changed int `json:"changed"`
	Already int `json:"already"`
	// NotScheduled: not on the schedule; none is added.
	NotScheduled int `json:"not_on_the_schedule"`
	BadLines     int `json:"bad_lines"`
}

// MarkImportant sets (or, with on false, takes away) the important mark of
// the lines' accounts that are on the schedule, which keeps them followed
// fully (tt.light). Nothing else of them changes. All or none: an error
// undoes the marks made before it. Its text never holds an account.
func MarkImportant(ctx context.Context, db *pgxpool.Pool, lines []Line, on bool) (Marked, error) {
	var m Marked
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		m = Marked{}
		for _, l := range lines {
			if l.Ref == "" {
				m.BadLines++
				continue
			}
			acc, known, err := dispatch.Resolve(ctx, tx, l.Ref)
			if err != nil {
				return err
			}
			var user int64
			if known {
				user = acc.UserID
			}
			ref, ok, err := ScheduleRef(ctx, tx, l.Ref, user)
			if err != nil {
				return err
			}
			if !ok {
				m.NotScheduled++
				continue
			}
			tag, err := tx.Exec(ctx, `UPDATE account_schedule SET important = $3
				WHERE (account_ref = $1 OR user_id = $2) AND important <> $3`, ref, nilIfZero(user), on)
			if err != nil {
				return err
			}
			if tag.RowsAffected() > 0 {
				m.Changed++
			} else {
				m.Already++
			}
		}
		return nil
	})
	if err != nil {
		return Marked{}, nameless(err)
	}
	return m, nil
}

// nameless drops an error's text, which can quote an account; a database
// error keeps its SQLSTATE.
func nameless(err error) error {
	var pg *pgconn.PgError
	switch {
	case errors.As(err, &pg):
		return errors.New("important: nothing changed: database error " + pg.Code)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return errors.New("important: nothing changed: stopped before the end")
	}
	return errors.New("important: nothing changed: the database could not be read")
}
