package service

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"go.uber.org/zap"
)

// Labels are closed over a fixed set. Neither request nor tenant identifiers
// are metric dimensions, and log sampling does not alter these counters.
type BillingStage uint8

const (
	BillingStagePrepare BillingStage = iota
	BillingStageAdmission
	BillingStageBegin
	BillingStageDedup
	BillingStageQueue
	BillingStageEffects
	BillingStageQuote
	BillingStageUsage
	BillingStageCommit
	BillingStageVerify
	BillingStageCache
	BillingStageApply
	BillingStageOutbox
	billingStageCount
)

var billingStageNames = [billingStageCount]string{"prepare", "admission", "begin", "dedup", "queue", "effects", "quote", "usage", "commit", "verify", "cache", "apply", "outbox"}

type billingFailure struct {
	stage    BillingStage
	cause    error
	outcome  string
	ref      string
	observed bool
}

func (f *billingFailure) Error() string { return f.cause.Error() }
func (f *billingFailure) Unwrap() error { return f.cause }

// AtBillingStage preserves errors.Is/errors.As and the earliest failing step.
func AtBillingStage(stage BillingStage, err error) error {
	if err == nil {
		return nil
	}
	var f *billingFailure
	if errors.As(err, &f) {
		return err
	}
	if stage >= billingStageCount {
		stage = BillingStageApply
	}
	return &billingFailure{stage: stage, cause: err}
}

var billingFailures [billingStageCount]atomic.Uint64
var billingUnknown atomic.Uint64
var billingReceiptsConfirmed atomic.Uint64
var billingStatsSince = time.Now().UTC()

// A matching durable receipt proves that the logical event exists. It cannot
// tell us which transaction wrote it. Do not re-issue a debit or cache delta.
func BillingCommitFailure(err error, confirmed bool) error {
	if confirmed {
		return &billingFailure{stage: BillingStageCommit, cause: err, outcome: "receipt_confirmed"}
	}
	return AtBillingStage(BillingStageCommit, errors.Join(ErrUsageBillingOutcomeUnknown, err))
}

func BillingReceiptConfirmed(err error) bool {
	var f *billingFailure
	return errors.As(err, &f) && f.outcome == "receipt_confirmed"
}

func observeBillingFailure(err error, requestID string, fallback BillingStage) error {
	if err == nil {
		return nil
	}
	var f *billingFailure
	stage, outcome := fallback, "failed"
	if errors.As(err, &f) {
		if f.observed {
			return err
		}
		stage = f.stage
		if f.outcome != "" {
			outcome = f.outcome
		}
	}
	if errors.Is(err, ErrUsageBillingOutcomeUnknown) {
		outcome = "unknown"
		billingUnknown.Add(1)
	} else if outcome == "receipt_confirmed" {
		billingReceiptsConfirmed.Add(1)
	}
	billingFailures[stage].Add(1)
	return &billingFailure{stage: stage, cause: err, outcome: outcome, ref: hashSensitiveValueForLog(requestID), observed: true}
}

// The HTTP middleware has already validated the correlation identifier. The
// billing key may contain a client-supplied value, so log only its fingerprint.
func UsageBillingFailureFields(ctx context.Context, err error) []zap.Field {
	rid, _ := ctx.Value(ctxkey.RequestID).(string)
	stage, outcome, ref := BillingStagePrepare, "failed", ""
	var f *billingFailure
	if errors.As(err, &f) {
		stage, ref = f.stage, f.ref
		if f.outcome != "" {
			outcome = f.outcome
		}
	}
	reason := "other"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		reason = "timeout"
	case errors.Is(err, context.Canceled):
		reason = "canceled"
	case errors.Is(err, ErrUsageBillingRequestConflict):
		reason = "conflict"
	case errors.Is(err, ErrUsageBillingOutcomeUnknown):
		reason = "unconfirmed"
	}
	return []zap.Field{zap.String("request_id", rid), zap.String("billing_ref", ref), zap.String("billing_stage", billingStageNames[stage]), zap.String("billing_outcome", outcome), zap.String("billing_failure", reason)}
}

// AdmissionStats aggregates local elapsed times. For transactions Wait ends
// when BeginTx returns. Single-statement reads have separate counters below.
type AdmissionStats struct {
	Started  uint64 `json:"started"`
	Rejected uint64 `json:"rejected"`
	WaitNS   int64  `json:"wait_ns"`
	HoldNS   int64  `json:"hold_ns"`
}

type admissionTimings struct {
	started, rejected atomic.Uint64
	wait, hold        atomic.Int64
}

var billingTimings, routeTimings, routeReadTimings admissionTimings

func (s *admissionTimings) snapshot() AdmissionStats {
	return AdmissionStats{Started: s.started.Load(), Rejected: s.rejected.Load(), WaitNS: s.wait.Load(), HoldNS: s.hold.Load()}
}
func (s *admissionTimings) begin(since time.Time, err error) func() {
	now := time.Now()
	s.wait.Add(now.Sub(since).Nanoseconds())
	if err != nil {
		s.rejected.Add(1)
		return func() {}
	}
	s.started.Add(1)
	return func() { s.hold.Add(time.Since(now).Nanoseconds()) }
}

func ObserveRouteTransaction(started time.Time, err error) func() {
	return routeTimings.begin(started, err)
}

// ObserveRouteRead covers single statements. Wait counts the local permit
// only. The SQL checkout and query are both included in the hold duration.
func ObserveRouteRead(started time.Time, err error) func() {
	return routeReadTimings.begin(started, err)
}

func ObserveBillingTransaction(started time.Time, err error) func() {
	return billingTimings.begin(started, err)
}

type BillingFailureStats struct {
	PostgresJournal  UsageOutboxStats  `json:"postgres_journal"`
	RouteReads       AdmissionStats    `json:"routing_reads"`
	ChatStreams      ChatDeliveryStats `json:"chat_streams"`
	Outbox           UsageOutboxStats  `json:"outbox"`
	Billing          AdmissionStats    `json:"billing_sql"`
	Routing          AdmissionStats    `json:"routing_sql"`
	Since            time.Time         `json:"since"`
	FailuresByStage  map[string]uint64 `json:"failures_by_stage"`
	Unknown          uint64            `json:"outcome_unknown"`
	ReceiptConfirmed uint64            `json:"receipt_confirmed"`
}

func UsageBillingFailureStats() BillingFailureStats {
	stats := BillingFailureStats{
		PostgresJournal: currentWalletJournal.Load().stats(),
		RouteReads:      routeReadTimings.snapshot(),
		ChatStreams:     chatDeliverySnapshot(),
		Outbox:          currentUsageOutbox.Load().stats(),
		Since:           billingStatsSince,
		FailuresByStage: make(map[string]uint64, len(billingFailures)),
		Unknown:         billingUnknown.Load(), ReceiptConfirmed: billingReceiptsConfirmed.Load(),
		Billing: billingTimings.snapshot(), Routing: routeTimings.snapshot(),
	}
	for i, label := range billingStageNames {
		stats.FailuresByStage[label] = billingFailures[i].Load()
	}
	return stats
}

// ChatDeliveryStats describes gateway writes, independent of usage settlement.
// Cancellations and write failures may overlap either terminal count.
type ChatDeliveryStats struct {
	DoneWritten         uint64 `json:"done_written"`
	WithoutDone         uint64 `json:"without_done"`
	WriteFailed         uint64 `json:"write_failed"`
	CanceledWithDone    uint64 `json:"canceled_with_done"`
	CanceledWithoutDone uint64 `json:"canceled_without_done"`
}

var chatDelivery struct {
	done, missing, failed, canceledWithDone, canceledWithoutDone atomic.Uint64
}

func RecordChatDelivery(done, failed, canceled bool) {
	if done {
		chatDelivery.done.Add(1)
		if canceled {
			chatDelivery.canceledWithDone.Add(1)
		}
	} else {
		chatDelivery.missing.Add(1)
		if canceled {
			chatDelivery.canceledWithoutDone.Add(1)
		}
	}
	if failed {
		chatDelivery.failed.Add(1)
	}
}

func chatDeliverySnapshot() ChatDeliveryStats {
	return ChatDeliveryStats{
		DoneWritten:         chatDelivery.done.Load(),
		WithoutDone:         chatDelivery.missing.Load(),
		WriteFailed:         chatDelivery.failed.Load(),
		CanceledWithDone:    chatDelivery.canceledWithDone.Load(),
		CanceledWithoutDone: chatDelivery.canceledWithoutDone.Load(),
	}
}
