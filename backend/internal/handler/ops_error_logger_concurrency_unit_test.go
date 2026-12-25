//go:build unit

package handler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type opsBurstRepository struct {
	service.OpsRepository
	gate     chan struct{}
	active   atomic.Int64
	peak     atomic.Int64
	inserted atomic.Int64
	batches  atomic.Int64
}

func (r *opsBurstRepository) InsertErrorLog(ctx context.Context, entry *service.OpsInsertErrorLogInput) (int64, error) {
	return r.BatchInsertErrorLogs(ctx, []*service.OpsInsertErrorLogInput{entry})
}

func (r *opsBurstRepository) BatchInsertErrorLogs(ctx context.Context, entries []*service.OpsInsertErrorLogInput) (int64, error) {
	active := r.active.Add(1)
	defer r.active.Add(-1)
	for peak := r.peak.Load(); active > peak; peak = r.peak.Load() {
		if r.peak.CompareAndSwap(peak, active) {
			break
		}
	}
	if r.gate != nil {
		select {
		case <-r.gate:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	r.batches.Add(1)
	r.inserted.Add(int64(len(entries)))
	return int64(len(entries)), nil
}

func TestOpsErrorLoggerBoundedFlushAndDrain(t *testing.T) {
	const workers = 32
	const jobs = workers*opsErrorLogBatchSize + 1
	setupOpsErrorLogTestQueue(t, jobs)
	opsErrorLogQueueBytes.Store(0)
	t.Cleanup(func() { resetOpsErrorLoggerStateForTest(t) })
	repo := &opsBurstRepository{gate: make(chan struct{})}
	unblock := sync.OnceFunc(func() { close(repo.gate) })
	defer unblock()
	ops := service.NewOpsService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	for range jobs {
		enqueueOpsErrorLog(ops, &service.OpsInsertErrorLogInput{StatusCode: 429})
	}
	require.Equal(t, int64(jobs), OpsErrorLogQueueLength())
	queue := opsErrorLogQueue
	for range workers {
		opsErrorLogWorkersWg.Go(func() { runOpsErrorLogWorker(queue) })
	}
	// Every worker has claimed a full batch. Keep the first two writes
	// blocked so the other workers must wait without touching the DB.
	require.Eventually(t, func() bool {
		return OpsErrorLogQueueLength() == 1 && repo.active.Load() >= 2
	}, 2*time.Second, time.Millisecond)
	require.Equal(t, int64(2), repo.peak.Load())
	require.Positive(t, OpsErrorLogQueueBytes())

	drained := make(chan bool, 1)
	go func() { drained <- StopOpsErrorLogWorkers() }()
	require.Eventually(t, func() bool { return OpsErrorLogQueueCapacity() == 0 }, 2*time.Second, time.Millisecond)
	unblock()
	require.True(t, <-drained)
	require.Equal(t, int64(2), repo.peak.Load())
	require.Equal(t, int64(jobs), repo.inserted.Load())
	require.Equal(t, int64(workers+1), repo.batches.Load())
	require.Equal(t, int64(jobs), OpsErrorLogProcessedTotal())
	require.Zero(t, OpsErrorLogQueueLength())
	require.Zero(t, OpsErrorLogQueueBytes())
	require.Zero(t, OpsErrorLogDroppedTotal())
}

func BenchmarkOpsErrorLoggerBurst32(b *testing.B) {
	const workers = 32
	const jobs = workers * opsErrorLogBatchSize
	repo := &opsBurstRepository{}
	ops := service.NewOpsService(repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	entries := make([]service.OpsInsertErrorLogInput, jobs)
	processed := opsErrorLogProcessed.Load()
	b.Cleanup(func() { opsErrorLogProcessed.Store(processed) })
	b.ReportAllocs()
	for b.Loop() {
		queue := make(chan opsErrorLogJob, jobs)
		for i := range entries {
			entries[i] = service.OpsInsertErrorLogInput{StatusCode: 429}
			queue <- opsErrorLogJob{ops: ops, entry: &entries[i]}
		}
		close(queue)
		opsErrorLogQueueLen.Add(jobs)
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() { runOpsErrorLogWorker(queue) })
		}
		wg.Wait()
	}
	require.Equal(b, int64(b.N)*jobs, repo.inserted.Load())
	require.LessOrEqual(b, repo.peak.Load(), int64(2))
	b.ReportMetric(float64(repo.peak.Load()), "peak_flushes")
}
