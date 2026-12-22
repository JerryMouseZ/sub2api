//go:build unit

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

type schedulePrimaryFixture struct {
	AccountRepository
	reads int
}

func (f *schedulePrimaryFixture) GetByID(_ context.Context, id int64) (*Account, error) {
	f.reads++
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
