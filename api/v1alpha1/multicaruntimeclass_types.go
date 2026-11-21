package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MulticaRuntimeClassSpec is the install settings shared by every
// MulticaRuntime that names the class.
type MulticaRuntimeClassSpec struct {
	// AX locates the ax-server.
	// +kubebuilder:validation:Required
	AX AXSpec `json:"ax"`

	// Atenet configures the atenet router the worker's conversation dial
	// tunnels through (ATENET_ROUTER_*).
	// +kubebuilder:validation:Required
	Atenet AtenetSpec `json:"atenet"`

	// Tasks sets the AX task defaults.
	// +optional
	Tasks TasksSpec `json:"tasks,omitempty"`

	// Bridge configures the worker (bridge) Deployment.
	// +optional
	Bridge BridgeSpec `json:"bridge,omitempty"`

	// Journal selects the worker's journal backend. Default: SQLite on an
	// emptyDir volume.
	// +optional
	Journal *JournalSpec `json:"journal,omitempty"`

	// CredentialNamespace is the namespace the workers' egress credential
	// Secrets live in (CREDENTIAL_NAMESPACE). Default: each MulticaRuntime's
	// own namespace. Every namespace with a runtime of this class can read
	// and overwrite every Secret in it. A worker Role and RoleBinding in
	// another namespace are not owned by the runtime: delete them by hand
	// after deleting the runtime or changing this field.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +optional
	CredentialNamespace string `json:"credentialNamespace,omitempty"`
}

// AXSpec locates the ax-server.
type AXSpec struct {
	// ServerEndpoint is the ax-server's gRPC endpoint as bare host:port
	// (AX_SERVER_ENDPOINT).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^[^\s/]+:[0-9]{1,5}$`
	ServerEndpoint string `json:"serverEndpoint"`

	// Insecure connects to serverEndpoint in plaintext, without TLS or a
	// bearer token (AX_API_INSECURE). Testing only.
	// +optional
	Insecure bool `json:"insecure,omitempty"`
}

// AtenetSpec carries the atenet router settings (ATENET_ROUTER_* env).
type AtenetSpec struct {
	// RouterEndpoint is the router's CONNECT-TLS listener as an absolute
	// http(s) URL (ATENET_ROUTER_ENDPOINT).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^https?://[^\s]+$`
	RouterEndpoint string `json:"routerEndpoint"`

	// PodIdentity mounts the worker's pod identity certificate and the
	// router CA and defaults routerCAFile and routerClientCertFile to them.
	// The router must allowlist spiffe://cluster.local/ns/<namespace>/sa/multica-ax-<runtime>.
	// +kubebuilder:default=true
	// +optional
	PodIdentity *bool `json:"podIdentity,omitempty"`

	// RouterCAFile is the router CA bundle path in the worker's filesystem
	// (ATENET_ROUTER_CA_FILE). Without podIdentity the operator does not
	// render the volume that provides it.
	// +kubebuilder:validation:MinLength=1
	// +optional
	RouterCAFile string `json:"routerCAFile,omitempty"`

	// RouterClientCertFile is the client certificate bundle path
	// (ATENET_ROUTER_CLIENT_CERT_FILE).
	// +kubebuilder:validation:MinLength=1
	// +optional
	RouterClientCertFile string `json:"routerClientCertFile,omitempty"`

	// RouterClientKeyFile is the client key path
	// (ATENET_ROUTER_CLIENT_KEY_FILE).
	// +kubebuilder:validation:MinLength=1
	// +optional
	RouterClientKeyFile string `json:"routerClientKeyFile,omitempty"`

	// RouterServerName overrides the tunnel's TLS server name
	// (ATENET_ROUTER_SERVER_NAME). Default: the endpoint host.
	// +kubebuilder:validation:MinLength=1
	// +optional
	RouterServerName string `json:"routerServerName,omitempty"`
}

// TasksSpec sets the AX task defaults.
type TasksSpec struct {
	// Image is the default task image (AX_TASK_IMAGE); a profile's taskImage
	// overrides it. Must be digest-pinned (repository@sha256:<64 hex>), else
	// InvalidSpec. Unset: the manager's -default-task-image.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Image string `json:"image,omitempty"`

	// Resources are the per-task limits. Only limits.cpu (AX_TASK_CPU_MILLIS,
	// default 2 cores) and limits.memory (AX_TASK_MEMORY_MB, rounded up to
	// MiB, default 2Gi) are supported.
	// +optional
	Resources *TaskResources `json:"resources,omitempty"`

	// TTL is how long an idle task is kept before the reaper deletes it
	// (AX_TASK_TTL). Default 168h.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^([0-9]+(\.[0-9]+)?(ns|us|µs|ms|s|m|h))+$`
	// +optional
	TTL *metav1.Duration `json:"ttl,omitempty"`

	// RunDeadline bounds one run (AX_RUN_DEADLINE). Default 1h.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^([0-9]+(\.[0-9]+)?(ns|us|µs|ms|s|m|h))+$`
	// +optional
	RunDeadline *metav1.Duration `json:"runDeadline,omitempty"`
}

// TaskResources are per-task compute limits.
type TaskResources struct {
	// Limits caps each task's cpu and memory.
	// +kubebuilder:validation:XValidation:rule="self.all(k, k in ['cpu', 'memory'])",message="only cpu and memory limits are supported"
	// +optional
	Limits corev1.ResourceList `json:"limits,omitempty"`
}

// BridgeSpec configures the worker (bridge) Deployment.
type BridgeSpec struct {
	// Image is the worker (bridge) image. When unset the manager's
	// -bridge-image flag (env MULTICA_AX_BRIDGE_IMAGE) applies. Pin
	// repository@sha256:<digest> in production.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Image string `json:"image,omitempty"`

	// Resources are the worker container's resources. Default: requests
	// cpu 100m and memory 128Mi, limits cpu 1 and memory 512Mi.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
}

// JournalType is a journal backend.
// +kubebuilder:validation:Enum=SQLite;Postgres
type JournalType string

// Journal backends.
const (
	JournalSQLite   JournalType = "SQLite"
	JournalPostgres JournalType = "Postgres"
)

// JournalSpec selects the journal backend (JOURNAL_BACKEND). Each worker is
// its journal's single writer; Postgres journals of different runtimes may
// share a database (locks are keyed by runtime identity).
// +kubebuilder:validation:XValidation:rule="(self.type == 'Postgres') == has(self.postgres)",message="postgres must be set exactly when type is Postgres"
// +kubebuilder:validation:XValidation:rule="!has(self.sqlite) || self.type == 'SQLite'",message="sqlite may only be set when type is SQLite"
type JournalSpec struct {
	// Type is the backend.
	// +kubebuilder:default=SQLite
	// +optional
	Type JournalType `json:"type,omitempty"`

	// SQLite configures the SQLite journal.
	// +optional
	SQLite *SQLiteJournal `json:"sqlite,omitempty"`

	// Postgres configures the Postgres journal. Required when type is
	// Postgres.
	// +optional
	Postgres *PostgresJournal `json:"postgres,omitempty"`
}

// SQLiteJournal configures the SQLite journal. The journal's directory is an
// emptyDir volume, so its history does not survive rescheduling; use
// Postgres where it must.
type SQLiteJournal struct {
	// Path is the journal file (JOURNAL_PATH). Default
	// /var/lib/multica-ax/journal/journal.db. The volume is mounted at the
	// parent of the file's directory, so the path needs at least three
	// components.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^(/[^/]+){3,}$`
	// +optional
	Path string `json:"path,omitempty"`
}

// PostgresJournal configures the Postgres journal.
type PostgresJournal struct {
	// URLSecretRef selects the DSN (JOURNAL_POSTGRES_URL); key defaults to
	// "url". It is read from each MulticaRuntime's namespace; the operator
	// does not copy Secrets between namespaces.
	// +kubebuilder:validation:Required
	URLSecretRef SecretKeySelector `json:"urlSecretRef"`
}

// MulticaRuntimeClassStatus reports whether the class is usable.
type MulticaRuntimeClassStatus struct {
	// ObservedGeneration is the metadata.generation the status reflects.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions holds the Accepted condition: True when the class renders
	// a config the worker's loader accepts, False with InvalidSpec otherwise.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,categories=multica,shortName=mrtc
// +kubebuilder:printcolumn:name="AX",type="string",JSONPath=".spec.ax.serverEndpoint"
// +kubebuilder:printcolumn:name="Journal",type="string",JSONPath=".spec.journal.type"
// +kubebuilder:printcolumn:name="Accepted",type="string",JSONPath=".status.conditions[?(@.type=='Accepted')].status"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.conditions[?(@.type=='Accepted')].reason"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MulticaRuntimeClass is a cluster-scoped set of install settings that
// MulticaRuntimes select by spec.runtimeClassName, as Gateways select a
// GatewayClass.
type MulticaRuntimeClass struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MulticaRuntimeClassSpec   `json:"spec,omitempty"`
	Status MulticaRuntimeClassStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MulticaRuntimeClassList is a list of MulticaRuntimeClass objects.
type MulticaRuntimeClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MulticaRuntimeClass `json:"items"`
}
