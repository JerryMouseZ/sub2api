//go:build integration

package repository

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

// Compare the whole persisted row, not just its count. The batch uses the
// normal INSERT privileges, defaults and type conversions of the single path.
func TestOpsErrorBatchMatchesSingleRow(t *testing.T) {
	ctx := context.Background()
	repo := NewOpsRepository(integrationDB)
	id := fmt.Sprintf("ops-batch-eq-%d", time.Now().UnixNano())
	host, zero, one, reqType, ip := int64(34), int64(0), 1, int16(2), "192.0.2.10"
	status, clientStatus := 0, 200
	j, msg := `[{"status_code":502}]`, "tab\tquote ' backslash \\"
	at := time.Date(2026, 4, 1, 12, 34, 56, 123456000, time.FixedZone("offset", 3600))
	input := &service.OpsInsertErrorLogInput{
		RequestID: id, ClientRequestID: id, UserID: &host, APIKeyID: &host, AccountID: &host,
		GroupID: &host, ClientIP: &ip, Platform: "openai", Model: "m", RequestPath: "/v1/chat/completions",
		Stream: true, InboundEndpoint: "/v1/chat/completions", UpstreamEndpoint: "/v1/responses",
		RequestedModel: "m", UpstreamModel: "m2", RequestType: &reqType, UserAgent: "fixture",
		ErrorPhase: "upstream", ErrorType: "transport_error", Severity: "P2", StatusCode: 502,
		ClientStatusCode: &clientStatus, StreamError: true, ErrorCode: "upstream_error",
		IsBusinessLimited: false, IsCountTokens: false, ErrorMessage: msg, ErrorBody: msg,
		ErrorSource: "upstream_transport", ErrorOwner: "provider", UpstreamStatusCode: &status,
		UpstreamErrorMessage: &msg, UpstreamErrorDetail: &msg, UpstreamErrorsJSON: &j, DurationMs: &zero,
		AuthLatencyMs: &host, RoutingLatencyMs: &host, UpstreamLatencyMs: &host, ResponseLatencyMs: &host,
		TimeToFirstTokenMs: &host, APIKeyPrefix: "testkey", CreatedAt: at,
	}
	sparse := &service.OpsInsertErrorLogInput{RequestID: id + "-nulls", ErrorPhase: "request", ErrorType: "test",
		Severity: "P2", StatusCode: one, CreatedAt: at}
	for _, entry := range []*service.OpsInsertErrorLogInput{input, sparse} {
		_, err := repo.InsertErrorLog(ctx, entry)
		require.NoError(t, err)
	}
	n, err := repo.BatchInsertErrorLogs(ctx, []*service.OpsInsertErrorLogInput{input, nil, sparse})
	require.NoError(t, err)
	require.EqualValues(t, 2, n)
	for _, entry := range []*service.OpsInsertErrorLogInput{input, sparse} {
		var count, versions int
		err := integrationDB.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT (to_jsonb(e)-'id')) FROM ops_error_logs e WHERE request_id=$1`, entry.RequestID).Scan(&count, &versions)
		require.NoError(t, err)
		require.Equal(t, 2, count)
		require.Equal(t, 1, versions)
	}
}

func TestOpsErrorBatchAtomicAcrossChunks(t *testing.T) {
	ctx := context.Background()
	repo := NewOpsRepository(integrationDB)
	prefix := fmt.Sprintf("ops-batch-chunk-%d-", time.Now().UnixNano())
	entries := make([]*service.OpsInsertErrorLogInput, 0, opsErrorLogChunkRows+3)
	for i := 0; i < opsErrorLogChunkRows+1; i++ {
		entries = append(entries, &service.OpsInsertErrorLogInput{RequestID: fmt.Sprintf("%s%d", prefix, i),
			ErrorPhase: "request", ErrorType: "test", Severity: "P2", CreatedAt: time.Now()})
	}
	entries = append([]*service.OpsInsertErrorLogInput{nil}, entries...)
	entries[len(entries)-1].ErrorType = strings.Repeat("x", 300)
	n, err := repo.BatchInsertErrorLogs(ctx, entries)
	require.Error(t, err)
	require.Zero(t, n)
	var count int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT count(*) FROM ops_error_logs WHERE request_id LIKE $1`, prefix+"%").Scan(&count))
	require.Zero(t, count, "a bad row in the second chunk must roll back the first chunk")
	entries[len(entries)-1].ErrorType = "test"
	n, err = repo.BatchInsertErrorLogs(ctx, entries)
	require.NoError(t, err)
	require.EqualValues(t, opsErrorLogChunkRows+1, n)
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT count(*) FROM ops_error_logs WHERE request_id LIKE $1`, prefix+"%").Scan(&count))
	require.EqualValues(t, n, count)
}
