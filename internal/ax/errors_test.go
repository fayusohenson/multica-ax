package ax

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestClassify(t *testing.T) {
	t.Run("not found wraps sentinel", func(t *testing.T) {
		in := status.Errorf(codes.NotFound, `gateway "g" not found in atespace "ns"`)
		err := classify(in)
		require.ErrorIs(t, err, ErrNotFound)
		require.ErrorContains(t, err, `gateway "g" not found in atespace "ns"`)
	})

	t.Run("already exists wraps sentinel", func(t *testing.T) {
		err := classify(status.Errorf(codes.AlreadyExists, `gateway "g" already exists`))
		require.ErrorIs(t, err, ErrAlreadyExists)
		require.ErrorContains(t, err, `gateway "g" already exists`)
	})

	t.Run("other gRPC codes pass through unchanged", func(t *testing.T) {
		in := status.Error(codes.ResourceExhausted, "pool full")
		require.Equal(t, in, classify(in))
		in = status.Error(codes.Unavailable, "down")
		require.Equal(t, in, classify(in))
		in = status.Error(codes.FailedPrecondition, "already exists and is immutable")
		require.Equal(t, in, classify(in))
	})

	t.Run("non-gRPC errors pass through unchanged", func(t *testing.T) {
		in := errors.New("boom")
		require.Equal(t, in, classify(in))
	})

	t.Run("nil stays nil", func(t *testing.T) {
		require.NoError(t, classify(nil))
	})
}

func TestIsTransient(t *testing.T) {
	require.True(t, IsTransient(status.Error(codes.ResourceExhausted, "pool full")))
	require.True(t, IsTransient(status.Error(codes.Unavailable, "down")))
	require.True(t, IsTransient(status.Error(codes.Internal, "resuming task on substrate: rpc error: code = ResourceExhausted desc = worker is full")))
	require.False(t, IsTransient(status.Error(codes.Internal, "saving task: disk full")))
	require.False(t, IsTransient(status.Error(codes.FailedPrecondition, "bad")))
	require.False(t, IsTransient(errors.New("boom")))
	require.False(t, IsTransient(nil))
	// Classified errors keep the code, so the check works on Client results.
	require.True(t, IsTransient(classify(status.Error(codes.ResourceExhausted, "pool full"))))
	require.False(t, IsTransient(classify(status.Error(codes.NotFound, "gone"))))
}
