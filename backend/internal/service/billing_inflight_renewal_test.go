package service

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type holdRenewalProbe struct {
	calls  atomic.Int64
	enter  chan struct{}
	resume chan struct{}
}

func (p *holdRenewalProbe) RenewInflightBalance(ctx context.Context, _ int64, _ string, _ time.Duration) (bool, error) {
	p.calls.Add(1)
	if p.enter != nil {
		select {
		case p.enter <- struct{}{}:
		default:
		}
		select {
		case <-p.resume:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return true, nil
}

func TestInflightRenewalStopsBeforeFirstTick(t *testing.T) {
	p := &holdRenewalProbe{}
	r := &InflightReservation{ttl: time.Hour}
	r.refs.Store(1)
	r.startRenewal(p)
	r.HandlerDone()
	r.Release()
	require.Zero(t, p.calls.Load())
}

func TestInflightRenewalJoinsAlreadyRunningRefresh(t *testing.T) {
	p := &holdRenewalProbe{enter: make(chan struct{}, 1), resume: make(chan struct{})}
	defer close(p.resume)
	r := &InflightReservation{ttl: 30 * time.Millisecond}
	r.refs.Store(1)
	r.startRenewal(p)
	select {
	case <-p.enter:
	case <-time.After(time.Second):
		t.Fatal("live long hold did not renew")
	}
	done := make(chan struct{})
	go func() { r.HandlerDone(); close(done) }()
	select {
	case <-done:
		t.Fatal("release did not wait for running renew")
	case <-time.After(35 * time.Millisecond):
	}
	p.resume <- struct{}{}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("release did not finish")
	}
	require.EqualValues(t, 1, p.calls.Load())
	r.Release()
	time.Sleep(25 * time.Millisecond)
	require.EqualValues(t, 1, p.calls.Load(), "a released reservation must not renew")
}

func BenchmarkInflightShortHoldLifecycle(b *testing.B) {
	p := &holdRenewalProbe{}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r := &InflightReservation{ttl: 15 * time.Minute}
			r.refs.Store(1)
			r.startRenewal(p)
			r.HandlerDone()
		}
	})
	if p.calls.Load() != 0 {
		b.Fatal("a short hold unexpectedly renewed")
	}
}
