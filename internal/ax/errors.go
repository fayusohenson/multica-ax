package ax

import (
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrNotFound is wrapped by errors for a Task or Gateway that does not exist.
var ErrNotFound = errors.New("ax: not found")

// IsTransient reports whether err means the worker pool has no room for the
// task (ResourceExhausted) or ax-server is briefly unreachable (Unavailable).
// Callers retry within the run deadline.
func IsTransient(err error) bool {
	switch status.Code(err) {
	case codes.ResourceExhausted, codes.Unavailable:
		return true
	case codes.Internal:
		// shortcut: ax-server reports Substrate's full pool as Internal with the
		// code in its message; match on a structured code once AX exposes one.
		return strings.Contains(status.Convert(err).Message(), "code = ResourceExhausted")
	}
	return false
}

// classify wraps NotFound gRPC errors in ErrNotFound. Every other error,
// including nil, passes through unchanged so status.Code still works on it.
func classify(err error) error {
	switch status.Code(err) {
	case codes.NotFound:
		return fmt.Errorf("%s: %w", status.Convert(err).Message(), ErrNotFound)
	default:
		return err
	}
}
