package substrate

import (
	"fmt"
	"slices"
	"strings"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
)

func buildTemplate(atespace string, spec TemplateSpec) (*ateapi.ActorTemplate, error) {
	if !ValidDigest(spec.Image) {
		return nil, fmt.Errorf("image %q must be pinned by a sha256 digest (…@sha256:<64 hex chars>)", spec.Image)
	}
	if spec.CPUMillis <= 0 {
		return nil, fmt.Errorf("CPUMillis must be > 0, got %d", spec.CPUMillis)
	}
	if spec.CPUMillis > MaxCPUMillis {
		return nil, fmt.Errorf("CPUMillis %d exceeds the %d mCPU limit", spec.CPUMillis, MaxCPUMillis)
	}
	if spec.MemoryMB <= 0 {
		return nil, fmt.Errorf("MemoryMB must be > 0, got %d", spec.MemoryMB)
	}

	fidelity, err := mapFidelity(spec.SnapshotFidelity)
	if err != nil {
		return nil, err
	}

	container := &ateapi.Container{
		Name:    spec.Name,
		Image:   spec.Image,
		Command: spec.Command,
		Args:    spec.Args,
	}
	for k, v := range spec.Env {
		container.Env = append(container.Env, &ateapi.EnvVar{Name: k, Value: v})
	}
	// Sort env for deterministic output.
	sortEnv(container.Env)

	var volumes []*ateapi.Volume
	if spec.MountTrustBundle {
		volumes = append(volumes, &ateapi.Volume{
			Name: "egress-trust-bundle",
			SystemInfo: &ateapi.SystemInfoVolumeSource{
				DataSources: []*ateapi.SystemInfoDataSource{{
					TrustBundle: &ateapi.TrustBundleDataSource{
						Names: []string{"egress-mitm.ate.dev", "system-roots.ate.dev"},
						Path:  "trust-bundle.pem",
					},
				}},
			},
		})
		container.VolumeMounts = append(container.VolumeMounts, &ateapi.VolumeMount{
			Name:      "egress-trust-bundle",
			MountPath: trustBundleMountPath,
		})
	}

	return &ateapi.ActorTemplate{
		Metadata:   &ateapi.ResourceMetadata{Atespace: atespace, Name: spec.Name},
		Containers: []*ateapi.Container{container},
		Volumes:    volumes,
		SnapshotConfig: &ateapi.SnapshotConfig{
			PreferredFidelity: fidelity,
		},
		Resources: &ateapi.ResourceRequirements{
			Limits: &ateapi.Resources{
				CpuMillicores: int64(spec.CPUMillis),
				MemoryBytes:   int64(spec.MemoryMB) << 20,
			},
		},
	}, nil
}

func sortEnv(env []*ateapi.EnvVar) {
	slices.SortFunc(env, func(a, b *ateapi.EnvVar) int {
		return strings.Compare(a.Name, b.Name)
	})
}

// MaxCPUMillis matches the upstream Resources.cpu_millicores maximum
// (+k8s:maximum=999999 in ateapi.proto). It is the authoritative CPU bound for
// TemplateSpec validation in both buildTemplate and setup.
const MaxCPUMillis = 999999

// ValidDigest reports whether image pins a digest: "<ref>@sha256:" followed by
// exactly 64 lowercase hex characters (the contract's digest grammar;
// uppercase would be rejected server-side).
func ValidDigest(image string) bool {
	_, digest, found := strings.CutLast(image, "@sha256:")
	if !found {
		return false
	}
	if len(digest) != 64 {
		return false
	}
	for _, r := range digest {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// mapFidelity maps a TemplateSpec.SnapshotFidelity string to the enum. "MEMORY"
// is the default; "VOLUMES" and "ROOTFS" are also accepted. "RESUME"/"DISK" are
// not enum members and are rejected.
func mapFidelity(s string) (ateapi.SnapshotFidelity, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "", "MEMORY":
		return ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, nil
	case "VOLUMES":
		return ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, nil
	case "ROOTFS":
		return ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, nil
	default:
		return 0, fmt.Errorf("unsupported snapshot fidelity %q (want MEMORY, VOLUMES, or ROOTFS)", s)
	}
}
