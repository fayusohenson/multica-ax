// Package workerpod states the bridge (worker) pod contract that the bridge
// binary, the operator's rendered Deployment and the deploy/helm/multica-ax
// chart share. The chart cannot import Go, so a parity test pins it.
package workerpod

import "time"

// HTTP surface of the bridge.
const (
	HealthPort = 8085
	ReadyPath  = "/readyz"
	LivePath   = "/healthz"
)

// Probe is a bridge container HTTP probe.
type Probe struct {
	Path             string
	PeriodSeconds    int32
	FailureThreshold int32
}

// The bridge's probes.
var (
	StartupProbe   = Probe{Path: LivePath, PeriodSeconds: 10, FailureThreshold: 90}
	ReadinessProbe = Probe{Path: ReadyPath, PeriodSeconds: 10, FailureThreshold: 3}
	LivenessProbe  = Probe{Path: LivePath, PeriodSeconds: 30, FailureThreshold: 3}
)

// Where the bridge reads its config file.
const (
	ConfigDir  = "/etc/multica-ax"
	ConfigFile = "config.json"
)

// UID is the distroless nonroot user the image runs as, and the pod's
// fsGroup, so it can write the journal volume's root.
const UID = 65532

// The SQLite journal volume and file. The bridge creates the journal's own
// directory in the volume, so it owns it without a root init container.
const (
	JournalVolumeDir = "/var/lib/multica-ax"
	JournalPath      = JournalVolumeDir + "/journal/journal.db"
)

// Router client TLS, projected from Substrate's podcert signers.
const (
	RouterTLSMountPath = "/var/run/atenet-router"
	RouterCAFile       = "ca.crt"
	RouterCertBundle   = "credential-bundle.pem"
	RouterCASigner     = "servicedns.podcert.ate.dev/identity"
	RouterCertSigner   = "podidentity.podcert.ate.dev/identity"
	RouterCertKeyType  = "ECDSAP256"
	// RouterCALabel selects the live trust bundle, not a canary.
	RouterCALabel      = "podcert.ate.dev/canarying"
	RouterCALabelValue = "live"
)

// TerminationGracePeriod covers the bridge's shutdown: the drain (capped at
// 10 minutes), cancelled runs failing themselves, suspending idle tasks and
// deregistering.
const TerminationGracePeriod = 1200 * time.Second

// Default worker resources.
const (
	CPURequest    = "100m"
	MemoryRequest = "128Mi"
	CPULimit      = "1"
	MemoryLimit   = "512Mi"
)

// SecretVerbs are what the bridge does to Secrets in its credential namespace.
// No list: it only touches Secrets whose names it derives.
var SecretVerbs = []string{"get", "create", "update", "delete"}

// Substrate's k8s.io credential provider and its namespace policy ConfigMap.
const (
	CredentialProviderNamespace  = "ate-system"
	CredentialProviderDeployment = "k8s-credential-provider"
	NamespacePolicyConfigMap     = "k8s-credential-provider-namespace-policy"
)

// ManagedBy is the app.kubernetes.io/managed-by value on the objects the
// operator renders; the operator caches only objects carrying it.
const (
	ManagedByLabel = "app.kubernetes.io/managed-by"
	ManagedBy      = "multica-ax-operator"
)
