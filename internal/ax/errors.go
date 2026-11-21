package ax

import (
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrNotFound is wrapped by errors for a Task or Gateway that does not exist.
var ErrNotFound = errors.New("ax: not found")

// ErrAlreadyExists is wrapped by errors for a Task or Gateway whose name is
// already taken.
var ErrAlreadyExists = errors.New("ax: already exists")

// IsTransient reports whether err means the worker pool has no room for the
// task (ResourceExhausted) or ax-server is briefly unreachable (Unavailable).
// Callers retry within the run deadline.
func IsTransient(err error) bool {
	switch status.Code(err) {
	case codes.ResourceExhausted, codes.Unavailable:
		return true
	}
	return false
}

// classify wraps NotFound and AlreadyExists gRPC errors in this package's
// sentinels. Every other error, including nil, passes through unchanged so
// status.Code still works on it.
func classify(err error) error {
	switch status.Code(err) {
	case codes.NotFound:
		return fmt.Errorf("%s: %w", status.Convert(err).Message(), ErrNotFound)
	case codes.AlreadyExists:
		return fmt.Errorf("%s: %w", status.Convert(err).Message(), ErrAlreadyExists)
	default:
		return err
	}
}
