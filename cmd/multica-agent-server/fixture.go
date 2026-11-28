//go:build fixture

package main

import (
	"github.com/fayusohenson/multica-ax/internal/agentserver"
	"github.com/fayusohenson/multica-ax/internal/agentserver/fixture"
)

// The scripted fixture harness is for test images only (images/fixture).
func init() {
	harnesses["fixture"] = func(stateDir, _ string) agentserver.Harness { return fixture.Harness{StateDir: stateDir} }
}
