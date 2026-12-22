//go:build unit

package service

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

type schedulePrimaryFixture struct {
	AccountRepository
	reads   int
	readErr error
}

func (f *schedulePrimaryFixture) GetByID(_ context.Context, id int64) (*Account, error) {
	f.reads++
	if f.readErr != nil {
		return nil, f.readErr
	}
	return &Account{ID: id}, nil
}

type scheduleProjectedFixture struct {
	*schedulePrimaryFixture
	err error
}

func (f scheduleProjectedFixture) SchedulingAccount(_ context.Context, id int64) (*Account, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &Account{ID: id, PerformancePaused: true}, nil
}

func TestSchedulingAccountProjectionDoesNotRetryAuthorityFailure(t *testing.T) {
	base := &schedulePrimaryFixture{}
	ordinary, err := readSchedulingAccount(t.Context(), base, 11)
	require.NoError(t, err)
	require.EqualValues(t, 11, ordinary.ID)
	projected := scheduleProjectedFixture{schedulePrimaryFixture: base}
	current, err := readSchedulingAccount(t.Context(), projected, 11)
	require.NoError(t, err)
	require.True(t, current.PerformancePaused)
	projected.err = errors.New("snapshot lost")
	denied, err := readSchedulingAccount(t.Context(), projected, 11)
	require.ErrorIs(t, err, projected.err)
	require.Nil(t, denied)
	require.Equal(t, 1, base.reads, "failure must not fall back to a separate or stale read")
}

func TestSchedulingAccountProjectionParentCache(t *testing.T) {
	repo := &schedulePrimaryFixture{readErr: context.DeadlineExceeded}
	lookup := newSchedulingParentLookup(t.Context(), repo)
	require.Nil(t, lookup(11))
	repo.readErr = nil
	parent := lookup(11)
	require.NotNil(t, parent)
	require.Same(t, parent, lookup(11))
	require.Equal(t, 2, repo.reads)

	repo.readErr = fmt.Errorf("parent: %w", ErrAccountNotFound)
	require.Nil(t, lookup(12))
	repo.readErr = nil
	require.Nil(t, lookup(12))
	require.Equal(t, 3, repo.reads)
}
