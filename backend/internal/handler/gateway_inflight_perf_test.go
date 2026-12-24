//go:build unit

package handler

import (
	"context"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type tokenEstimateRecorder struct {
	requests []service.InflightEstimateRequest
	checks   int
}

func (r *tokenEstimateRecorder) RegionalFundsReadiness() *service.RegionalMetering {
	r.checks++
	return nil
}

func (r *tokenEstimateRecorder) EstimateInflightReservation(_ context.Context, _ *service.APIKey, req service.InflightEstimateRequest) (float64, bool) {
	r.requests = append(r.requests, req)
	return 0, false
}

func TestGatewayInflightLazyToken(t *testing.T) {
	cfg := &config.Config{}
	billing := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billing.Stop)
	est := &tokenEstimateRecorder{}
	body := []byte(`{"MAX_TOKENS":42,"\u006d\u0061\u0078_tokens":17}`)
	key := &service.APIKey{UserID: 11, User: &service.User{ID: 11}}
	c := newInflightTestGinContext()
	run := func(sub *service.UserSubscription) error {
		t.Helper()
		release, err := reserveTokenInflightBalance(c, billing, est, key, sub, "model", body)
		release()
		return err
	}
	before := c.Request
	require.NoError(t, run(nil))
	require.NotSame(t, before, c.Request)
	require.Equal(t, 1, est.checks)
	require.Empty(t, est.requests)

	team := int64(7)
	key.TeamID = &team
	require.ErrorIs(t, run(nil), service.ErrBillingServiceUnavailable)
	want := service.InflightEstimateRequest{Kind: service.InflightEstimateToken, Model: "model", BodyBytes: len(body), MaxTokens: 17}
	require.Equal(t, []service.InflightEstimateRequest{want}, est.requests)
	require.Equal(t, 1, est.checks)
	key.TeamID = nil

	repo := &depositHandlerRepo{}
	ctx, done := repo.begin(t)
	defer done()
	c.Request = c.Request.WithContext(ctx)
	group := int64(4)
	key.GroupID = &group
	key.Group = &service.Group{ID: group, SubscriptionType: service.SubscriptionTypeSubscription}
	sub := &service.UserSubscription{ID: 3, UserID: 11, GroupID: group}
	require.NoError(t, run(sub))
	require.Equal(t, 1, repo.reserved)
	require.True(t, service.TeamRequestFromContext(c.Request.Context()).Personal())

	cfg.Billing.InflightReservation.Enabled = true
	c = newInflightTestGinContext()
	require.NoError(t, run(sub))
	require.Len(t, est.requests, 1)
	key.Group = nil
	require.NoError(t, run(nil))
	require.Equal(t, []service.InflightEstimateRequest{want, want}, est.requests)
}

func BenchmarkRequestMaxOutputTokensChat(b *testing.B) {
	body := []byte(`{"messages":[{"role":"assistant","content":"` + strings.Repeat("x", 1331<<10) + `"}]}`)
	b.Run("noLimit", func(b *testing.B) {
		b.SetBytes(int64(len(body)))
		for b.Loop() {
			if requestMaxOutputTokens(body) != 0 {
				b.Fatal("unexpected limit")
			}
		}
	})
	b.Run("disabled", func(b *testing.B) {
		billing := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, &config.Config{}, nil)
		b.Cleanup(billing.Stop)
		c := newInflightTestGinContext()
		est := &countingEstimator{}
		key := &service.APIKey{User: &service.User{ID: 11}}
		for b.Loop() {
			done, err := reserveTokenInflightBalance(c, billing, est, key, nil, "model", body)
			if err != nil {
				b.Fatal(err)
			}
			done()
		}
	})
}
