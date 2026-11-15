package substrate

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
)

func TestAdapterCheckTemplate(t *testing.T) {
	tpl, err := buildTemplate("multica", sampleSpec())
	require.NoError(t, err)

	check := func(t *testing.T, existing *ateapi.ActorTemplate) (*fakeControl, error) {
		t.Helper()
		fc := &fakeControl{existingTemplate: existing}
		a := adapterWithControl(t, fc)
		return fc, a.CheckTemplate(context.Background(), sampleSpec())
	}

	t.Run("matching", func(t *testing.T) {
		fc, err := check(t, cloneTemplate(tpl))
		require.NoError(t, err)
		require.Empty(t, fc.templates, "CheckTemplate never creates")
		require.Len(t, fc.gotTemplates, 1)
	})

	t.Run("absent", func(t *testing.T) {
		fc, err := check(t, nil)
		require.ErrorIs(t, err, ErrNotFound)
		require.Empty(t, fc.templates)
	})

	t.Run("drift", func(t *testing.T) {
		existing := cloneTemplate(tpl)
		existing.Containers[0].Image = "other@sha256:" + sampleDigest
		fc, err := check(t, existing)
		var drift *ErrTemplateDrift
		require.ErrorAs(t, err, &drift)
		require.Contains(t, drift.Fields, "image")
		require.Empty(t, fc.templates, "CheckTemplate never overwrites a drifted template")
	})

	t.Run("resource drift", func(t *testing.T) {
		existing := cloneTemplate(tpl)
		existing.Resources.Limits.MemoryBytes = 1
		existing.Resources.Limits.CpuMillicores = 1
		_, err := check(t, existing)
		var drift *ErrTemplateDrift
		require.ErrorAs(t, err, &drift)
		require.Contains(t, drift.Fields, "memory")
		require.Contains(t, drift.Fields, "cpu")
	})

	t.Run("trust bundle drift", func(t *testing.T) {
		existing := cloneTemplate(tpl)
		existing.Volumes = nil
		existing.Containers[0].VolumeMounts = nil
		_, err := check(t, existing)
		var drift *ErrTemplateDrift
		require.ErrorAs(t, err, &drift)
		require.Contains(t, drift.Fields, "trust bundle")
	})
}

func TestTemplateDriftInvalidFidelity(t *testing.T) {
	tpl, err := buildTemplate("multica", sampleSpec())
	require.NoError(t, err)

	spec := sampleSpec()
	spec.SnapshotFidelity = "DISK"
	require.Contains(t, templateDrift(tpl, spec), "snapshot fidelity")
}

// A template with zero containers cannot carry the spec's command/args/env:
// the drift report must include "containers" so the rename decision is complete.
func TestTemplateDriftZeroContainersReportsContainers(t *testing.T) {
	fields := templateDrift(&ateapi.ActorTemplate{}, sampleSpec())
	require.Contains(t, fields, "containers")

	// A spec with no command/args/env relies on the image comparison alone; the
	// zero-container case then reports no container-content drift.
	plain := sampleSpec()
	plain.Command = nil
	plain.Args = nil
	plain.Env = nil
	require.NotContains(t, templateDrift(&ateapi.ActorTemplate{}, plain), "containers")
}

func TestCheckTemplateAdapterTransportFailureIsNotNotFound(t *testing.T) {
	a, _ := newTestAdapter(t)
	_ = a.Close()
	err := a.CheckTemplate(context.Background(), sampleSpec())
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrNotFound))
}
