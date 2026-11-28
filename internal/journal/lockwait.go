package journal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// LockWait outlasts a draining predecessor's shutdown but fits the worker's
// startup probe window.
const LockWait = 13 * time.Minute

// waitForLock polls try until it takes the lock, ctx ends or wait elapses. A
// held lock is usually a draining predecessor, so it is retried, not failed.
// holder names the current holder (or "") for the log and the final error.
func waitForLock(ctx context.Context, wait, poll time.Duration, heldMsg string, try func() (bool, error), holder func() string) error {
	deadline := time.Now().Add(wait)
	logged := false
	for {
		ok, err := try()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		h := holder()
		if !time.Now().Before(deadline) {
			if h != "" {
				return fmt.Errorf("%s (holder %s)", heldMsg, h)
			}
			return errors.New(heldMsg)
		}
		if !logged {
			slog.Info(heldMsg+"; waiting", "holder", h, "wait", wait)
			logged = true
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("journal: waiting for journal lock: %w", ctx.Err())
		case <-time.After(min(poll, time.Until(deadline))):
		}
	}
}
