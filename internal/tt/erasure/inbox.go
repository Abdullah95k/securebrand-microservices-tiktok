package erasure

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/emit"
)

// Inbox reads lifecycle.erasure.v1 and records every request for a TikTok
// account in tt.erasures, in any mode but off: the leader's Applier counts
// or carries it out. Recording again (a replay of the topic after a
// restore) sets the request pending again, and applying it again changes
// nothing that is already done; the first replacement ID recorded for a
// subject stays.
type Inbox struct {
	DB     *pgxpool.Pool
	Secret []byte
	// Options are the contract's checks (tt.content.production).
	Options conformance.Options
}

// Handle is the consumer's handler for one record.
func (in *Inbox) Handle(ctx context.Context, rec *kgo.Record) error {
	if rec.Value == nil {
		// Erasure records are kept for good; a tombstone undoes nothing.
		metrics.ErasureRecords.WithLabelValues("tombstone").Inc()
		return nil
	}
	var m lifecyclev1.Erasure
	if err := proto.Unmarshal(rec.Value, &m); err != nil {
		metrics.ErasureRecords.WithLabelValues("invalid").Inc()
		slog.Warn("erasure: undecodable record, skipped", "partition", rec.Partition, "offset", rec.Offset)
		return nil
	}
	outcome, err := in.record(ctx, &m)
	if err != nil {
		return err
	}
	if err := in.answerable(ctx, &m, outcome); err != nil {
		return err
	}
	metrics.ErasureRecords.WithLabelValues(outcome).Inc()
	if outcome != "recorded" {
		// The request id and the event id name the request, never the
		// person; the subject id is never logged.
		slog.Info("erasure: record not for tks", "outcome", outcome, "request", m.GetRequestId(), "event", m.GetEventId())
	}
	return nil
}

// answerable keeps a refused request for the Applier to answer REFUSED once
// erasures are applied; a request recorded after all takes its refusal
// away. A record that is no TikTok account's, or whose request id is
// missing or names a subject, can't be answered and is only counted.
func (in *Inbox) answerable(ctx context.Context, m *lifecyclev1.Erasure, outcome string) error {
	if outcome == "recorded" {
		_, err := in.DB.Exec(ctx, `DELETE FROM erasure_refusals WHERE request_id = $1`, m.GetRequestId())
		return err
	}
	reason := map[string]string{"invalid": refusedInvalid, "conflict": refusedTaken}[outcome]
	if reason == "" || m.GetPlatform() != Platform || m.GetSubjectType() != lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT ||
		conformance.ErasureOutcome(newOutcome(m.GetRequestId(), lifecyclev1.ErasureResult_ERASURE_RESULT_REFUSED,
			refusalReasons[reason], time.Now()), in.Options) != nil {
		return nil
	}
	_, err := in.DB.Exec(ctx, `INSERT INTO erasure_refusals (request_id, reason) VALUES ($1, $2)
		ON CONFLICT (request_id) DO UPDATE SET reason = EXCLUDED.reason, received_at = now(), sent_at = NULL`, m.GetRequestId(), reason)
	return err
}

// record keeps one request and returns the outcome.
func (in *Inbox) record(ctx context.Context, m *lifecyclev1.Erasure) (string, error) {
	switch m.GetSubjectType() {
	case lifecyclev1.SubjectType_SUBJECT_TYPE_PERSON:
		// A person known only by their face: tks keeps no face data.
		return "person", nil
	case lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT:
	default:
		return "invalid", nil
	}
	if m.GetPlatform() != Platform {
		return "other_platform", nil
	}
	// The check's messages quote the subject id, so they are not logged.
	if conformance.Erasure(m, in.Options) != nil {
		return "invalid", nil
	}
	userID, ok := SubjectUserID(m.GetSubjectId())
	if !ok || !ValidReplacement(m.GetReplacementId()) {
		return "invalid", nil
	}
	e := NewEntry(in.Secret, m.GetReplacementId())
	var requested any
	if t := m.GetRequestedAt(); t != nil {
		requested = t.AsTime()
	}
	_, err := in.DB.Exec(ctx, `INSERT INTO erasures AS x (subject_key, replacement_id, stand_in_user_id, stand_in_key,
			pending_user_id, event_id, request_id, owner_order_ref, requested_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (subject_key) DO UPDATE SET pending_user_id = EXCLUDED.pending_user_id, received_at = now(),
			event_id = EXCLUDED.event_id, request_id = EXCLUDED.request_id, owner_order_ref = EXCLUDED.owner_order_ref,
			requested_at = EXCLUDED.requested_at, counted_at = NULL, rechecked_at = NULL`,
		emit.AuthorKey(in.Secret, userID), e.ReplacementID, e.StandIn, e.StandInKey, userID,
		m.GetEventId(), m.GetRequestId(), m.GetOwnerOrderRef(), requested)
	var pe *pgconn.PgError
	if errors.As(err, &pe) && pe.Code == "23505" {
		// The replacement ID is another subject's already.
		return "conflict", nil
	}
	if err != nil {
		return "", err
	}
	return "recorded", nil
}
