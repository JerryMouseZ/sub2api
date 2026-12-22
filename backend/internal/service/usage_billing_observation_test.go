//go:build unit

package service

import (
	"context"
	"errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"testing"
)

func TestBillingFailureIsCountedOnceWithoutSampling(t *testing.T) {
	ctx := context.WithValue(t.Context(), ctxkey.RequestID, "request-1234")
	before := UsageBillingFailureStats()
	failure := AtBillingStage(BillingStageDedup, context.DeadlineExceeded)
	failure = observeBillingFailure(failure, "client:synthetic-correlation-value", BillingStageApply)
	failure = observeBillingFailure(failure, "", BillingStagePrepare)
	require.ErrorIs(t, failure, context.DeadlineExceeded)
	after := UsageBillingFailureStats()
	require.Equal(t, before.FailuresByStage["dedup"]+1, after.FailuresByStage["dedup"])
	require.Equal(t, before.FailuresByStage["prepare"], after.FailuresByStage["prepare"])
	enc := zapcore.NewMapObjectEncoder()
	for _, field := range UsageBillingFailureFields(ctx, failure) {
		field.AddTo(enc)
	}
	require.Equal(t, "request-1234", enc.Fields["request_id"])
	require.Equal(t, "timeout", enc.Fields["billing_failure"])
	require.Equal(t, "dedup", enc.Fields["billing_stage"])
	require.Equal(t, "failed", enc.Fields["billing_outcome"])
	require.Equal(t, hashSensitiveValueForLog("client:synthetic-correlation-value"), enc.Fields["billing_ref"])
	require.NotContains(t, enc.Fields["billing_ref"], "synthetic")
}

func TestBillingCommitFailurePreservesUncertainty(t *testing.T) {
	cause := errors.New("commit acknowledgement lost")
	for _, confirmed := range []bool{true, false} {
		failure := observeBillingFailure(BillingCommitFailure(cause, confirmed), "test", BillingStageApply)
		require.Equal(t, confirmed, BillingReceiptConfirmed(failure))
		require.Equal(t, !confirmed, errors.Is(failure, ErrUsageBillingOutcomeUnknown))
		require.ErrorIs(t, failure, cause)
	}
	require.NoError(t, AtBillingStage(BillingStageDedup, nil))
}
