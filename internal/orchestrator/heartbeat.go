package orchestrator

import (
	"context"
	"time"

	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

// HeartbeatLoop heartbeats Multica immediately and then on the configured
// cadence until ctx is cancelled. Failures are logged and retried next tick.
func (o *Orchestrator) HeartbeatLoop(ctx context.Context) {
	o.sendHeartbeat(ctx)
	ticker := time.NewTicker(o.heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.sendHeartbeat(ctx)
		}
	}
}

// sendHeartbeat heartbeats every runtime and answers each pending model-list
// request right away: the server expires such requests 30s after creation.
// Readiness advances only when no runtime is gone.
func (o *Orchestrator) sendHeartbeat(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	beats := o.multica.Heartbeat(ctx)
	acked, gone := false, false
	for _, beat := range beats {
		switch {
		case multicaclient.IsNotFound(beat.Err):
			o.MarkRuntimeGone(beat.RuntimeID)
			gone = true
		case beat.Err != nil:
			if ctx.Err() == nil {
				o.logger.Warn("heartbeat failed", "runtime_id", beat.RuntimeID, "error", beat.Err)
			}
		default:
			acked = true
			if req := beat.Ack.PendingModelList; req != nil && req.ID != "" {
				o.reportModelList(ctx, beat.RuntimeID, req.ID)
			}
		}
	}
	if acked && !gone {
		o.lastHeartbeatNanos.Store(time.Now().UnixNano())
	}
}

// MarkRuntimeGone degrades readiness after Multica reports a runtime row
// deleted: readiness gates on LastHeartbeat. The runtime's next claim gets a
// 404, which exits the bridge so the restart registers it again.
func (o *Orchestrator) MarkRuntimeGone(runtimeID string) {
	profile, harness, _ := o.runtimeProfile(runtimeID)
	o.lastHeartbeatNanos.Store(0)
	o.logger.Warn("multica reports the runtime row as gone; readiness degraded until its next claim fails and the bridge restarts to re-register it",
		"runtime_id", runtimeID, "profile", profile, "harness", harness)
}

// LastHeartbeat returns the time of the last successful heartbeat, or the zero
// time when none has succeeded.
func (o *Orchestrator) LastHeartbeat() time.Time {
	n := o.lastHeartbeatNanos.Load()
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}
