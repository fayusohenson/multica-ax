// Package identity derives the IDs and names a bridge's runtimes and
// resources are known by. Multica, AX and Kubernetes persist them, so any
// change orphans what was created under the old value.
package identity

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

const hashLen = 8

func hashHex(s string, n int) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:n]
}

// NativeDaemonID is stable so restarts reuse the same runtime rows.
func NativeDaemonID(workspaceID, bridgeName, profile string) string {
	return "multica-ax-" + hashHex(workspaceID+"\n"+bridgeName+"\n"+profile, 32)
}

// RuntimeKey is the task-name fragment of one bridge's runtimes. Their daemon
// IDs derive from the workspace and the bridge name, so two bridges sharing an
// atespace never share a task, its gateway or its token Secret.
func RuntimeKey(workspaceID, bridgeName string) string {
	return hashHex(workspaceID+"\n"+bridgeName, hashLen)
}

// HashSuffix keeps names shortened from distinct inputs distinct.
func HashSuffix(s string) string {
	return "-" + hashHex(s, hashLen)
}

// ShortName returns base+suffix within limit bytes; an empty base becomes "x".
func ShortName(base, suffix string, limit int, cutset string) string {
	if len(base)+len(suffix) > limit {
		base = strings.TrimRight(base[:limit-len(suffix)], cutset)
	}
	if base == "" {
		base = "x"
	}
	return base + suffix
}

// Host is one profile's Multica host: a daemon with one runtime per harness.
type Host struct {
	Profile    string
	DaemonID   string
	DeviceName string
	Runtimes   []Runtime
}

// Runtime is a host's runtime for one harness.
type Runtime struct {
	Harness  string
	Name     string
	Provider string
}
