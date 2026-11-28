package journal

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWaitForLock(t *testing.T) {
	ctx := context.Background()
	holder := func() string { return "h" }

	calls := 0
	require.NoError(t, waitForLock(ctx, time.Second, time.Millisecond, "held", func() (bool, error) {
		calls++
		return calls == 3, nil
	}, holder))
	require.Equal(t, 3, calls)

	err := waitForLock(ctx, 20*time.Millisecond, time.Millisecond, "held", func() (bool, error) { return false, nil }, holder)
	require.EqualError(t, err, "held (holder h)")

	boom := errors.New("boom")
	require.ErrorIs(t, waitForLock(ctx, time.Second, time.Millisecond, "held", func() (bool, error) { return false, boom }, holder), boom)

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, waitForLock(cctx, time.Second, time.Millisecond, "held", func() (bool, error) { return false, nil }, holder), context.Canceled)
}
