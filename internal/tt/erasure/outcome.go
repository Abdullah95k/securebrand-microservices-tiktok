package erasure

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/content"
)

// Service is tks's name in lifecycle.erasure_outcomes.v1.
const Service = "tks"

const (
	refusedInvalid = "invalid"
	refusedTaken   = "replacement_taken"
)

var refusalReasons = map[string]lifecyclev1.ErasureRefusal{
	refusedInvalid: lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_INVALID,
	refusedTaken:   lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_REPLACEMENT_TAKEN,
}

// newOutcome is tks's answer to a request about a TikTok account. It names
// neither the subject nor the replacement.
func newOutcome(request string, result lifecyclev1.ErasureResult, reason lifecyclev1.ErasureRefusal, at time.Time) *lifecyclev1.ErasureOutcome {
	sum := sha256.Sum256([]byte(Service + "|" + request + "|" + result.String() + "|" + strconv.FormatInt(at.UnixMicro(), 10)))
	return &lifecyclev1.ErasureOutcome{EventId: hex.EncodeToString(sum[:]), RequestId: request, Service: Service, Platform: Platform,
		SubjectType: lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT, Result: result, Reason: reason, FinishedAt: timestamppb.New(at)}
}

// answer sends one outcome and waits for it to be written.
func (a *Applier) answer(ctx context.Context, m *lifecyclev1.ErasureOutcome) error {
	if err := conformance.ErasureOutcome(m, a.Options); err != nil {
		return fmt.Errorf("erasure: outcome breaks the contract: %w", err)
	}
	rec, err := content.Record(a.Producer, content.TopicErasureOutcome, m.RequestId+":"+Service, m)
	if err != nil {
		return err
	}
	if err := a.Producer.ProduceSync(ctx, rec); err != nil {
		return fmt.Errorf("erasure: outcome: %w", err)
	}
	metrics.ErasureOutcomes.WithLabelValues(m.Result.String()[len("ERASURE_RESULT_"):]).Inc()
	return nil
}

// refusals answers the refused requests not answered yet, those of record
// mode included.
func (a *Applier) refusals(ctx context.Context) error {
	rows, err := a.DB.Query(ctx, `SELECT request_id, reason FROM erasure_refusals WHERE sent_at IS NULL ORDER BY received_at LIMIT 100`)
	if err != nil {
		return fmt.Errorf("erasure: refusals: %w", err)
	}
	type refusal struct{ Request, Reason string }
	rs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[refusal])
	if err != nil {
		return err
	}
	for _, r := range rs {
		if err := a.answer(ctx, newOutcome(r.Request, lifecyclev1.ErasureResult_ERASURE_RESULT_REFUSED, refusalReasons[r.Reason], a.now())); err != nil {
			return err
		}
		if _, err := a.DB.Exec(ctx, `UPDATE erasure_refusals SET sent_at = $2 WHERE request_id = $1`, r.Request, a.now()); err != nil {
			return err
		}
	}
	return nil
}
