package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

type narrowModerationVersionProbe struct {
	*moderationRecoveryRepo
	version int64
	err     error
}

func (r *narrowModerationVersionProbe) GetModerationUserVersion(context.Context, int64) (int64, error) {
	return r.version, r.err
}

func TestCaptureModerationUserVersionNarrowNoFallbackOnFailure(t *testing.T) {
	r := &narrowModerationVersionProbe{moderationRecoveryRepo: &moderationRecoveryRepo{}, version: 0}
	s := &ContentModerationService{repo: r}
	require.Equal(t, int64(0), *s.CaptureModerationUserVersion(t.Context(), 7))
	r.version = 12
	require.Equal(t, int64(12), *s.CaptureModerationUserVersion(t.Context(), 7))
	r.err = errors.New("failed authoritative lookup")
	require.Nil(t, s.CaptureModerationUserVersion(t.Context(), 7))
	require.Nil(t, s.CaptureModerationUserVersion(t.Context(), 0))
	require.Zero(t, r.readCount, "error must not reuse another version")
}
