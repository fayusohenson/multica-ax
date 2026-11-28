package config

import (
	"maps"
	"slices"

	"github.com/fayusohenson/multica-ax/internal/identity"
)

// Hosts lists each profile's host; a profile with no harness has none.
func (cfg Config) Hosts() []identity.Host {
	var out []identity.Host
	for _, name := range slices.Sorted(maps.Keys(cfg.Profiles)) {
		h := identity.Host{
			Profile:    name,
			DaemonID:   identity.NativeDaemonID(cfg.Multica.WorkspaceID, cfg.Multica.BridgeName, name),
			DeviceName: cfg.Profiles[name].DisplayName,
		}
		for _, harness := range cfg.ProfileHarnesses(name) {
			h.Runtimes = append(h.Runtimes, identity.Runtime{Harness: harness, Name: HarnessLabel(harness), Provider: HarnessProvider(harness)})
		}
		if len(h.Runtimes) > 0 {
			out = append(out, h)
		}
	}
	return out
}

// RuntimeChanges lists the changes to the registered runtimes.
func RuntimeChanges(old, next Config) []string {
	byProfile := func(cfg Config) map[string]identity.Host {
		out := map[string]identity.Host{}
		for _, h := range cfg.Hosts() {
			out[h.Profile] = h
		}
		return out
	}
	harnesses := func(h identity.Host) []string {
		var out []string
		for _, rt := range h.Runtimes {
			out = append(out, rt.Harness)
		}
		return out
	}
	o, n := byProfile(old), byProfile(next)
	var changes []string
	for _, name := range slices.Sorted(maps.Keys(o)) {
		nr, ok := n[name]
		if !ok {
			changes = append(changes, "profile "+name+" removed")
			continue
		}
		if !slices.Equal(harnesses(o[name]), harnesses(nr)) {
			changes = append(changes, "profile "+name+" harnesses")
		}
		if o[name].DeviceName != nr.DeviceName {
			changes = append(changes, "profile "+name+" display_name")
		}
	}
	for _, name := range slices.Sorted(maps.Keys(n)) {
		if _, ok := o[name]; !ok {
			changes = append(changes, "profile "+name+" added")
		}
	}
	return changes
}
