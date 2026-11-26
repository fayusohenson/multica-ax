// Package controller implements the multica-ax operator. The MulticaAXBridge
// reconciler renders one worker Deployment and its config Secret from the CR,
// the profiles it lists and the agent credentials in its namespace. Beyond
// the Kubernetes API it only reads and sets the visibility of the runtimes its
// worker registers in Multica, or, in managed mode, declares them as
// multica-operator.dev MulticaRuntimes; it holds no run state.
package controller

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"math"
	"path"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/kube"
	"github.com/fayusohenson/multica-ax/internal/multicaclient"
)

const (
	workerAppName      = "multica-ax"
	configMountPath    = "/etc/multica-ax"
	routerTLSMountPath = "/var/run/atenet-router"
	configFileName     = "config.json"
	// configHashAnnotation on the pod template rolls the worker whenever
	// anything it consumes changes, including referenced Secrets, and
	// whenever the operator renders the template differently.
	configHashAnnotation = "multica-ax.dev/config-hash"

	tokenEnvName          = "MULTICA_TOKEN"
	serverPasswordEnvName = "MULTICA_AGENT_SERVER_PASSWORD"
	postgresURLEnvName    = "JOURNAL_POSTGRES_URL"
)

// secretRef is one Secret-backed worker environment variable.
type secretRef struct {
	field      string
	env        string
	ref        multicavaxv1alpha1.SecretKeySelector
	defaultKey string
}

func (s secretRef) key() string {
	if s.ref.Key != "" {
		return s.ref.Key
	}
	return s.defaultKey
}

func (s secretRef) envVar() corev1.EnvVar {
	return corev1.EnvVar{Name: s.env, ValueFrom: &corev1.EnvVarSource{
		SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: s.ref.Name},
			Key:                  s.key(),
		},
	}}
}

// connection is how a bridge reaches Multica, from spec.standalone or
// spec.managed.
type connection struct {
	ServerURL string
	// ServerURLField and TokenField name the URL's and the token Secret's
	// source, for messages.
	ServerURLField string
	TokenField     string
	TokenRef       multicavaxv1alpha1.SecretKeySelector
	// WorkspaceID is standalone.workspaceID; empty reads the token Secret.
	WorkspaceID string
	// RuntimeRefs are the MulticaToken's serverRef or accountRef and
	// workspaceRef, copied into each MulticaRuntime; nil when standalone.
	RuntimeRefs map[string]any
}

// standaloneConnection is the connection spec.standalone declares.
func standaloneConnection(s *multicavaxv1alpha1.StandaloneConnection) *connection {
	return &connection{
		ServerURL:      s.ServerURL,
		ServerURLField: "spec.standalone.serverURL",
		TokenField:     "spec.standalone.tokenSecretRef",
		TokenRef:       s.TokenSecretRef,
		WorkspaceID:    s.WorkspaceID,
	}
}

// secretRefs lists the worker's Secret-backed env vars in render order. All
// of them, including the class's journal DSN, are read from the bridge's
// namespace.
func secretRefs(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, conn *connection) []secretRef {
	refs := []secretRef{
		{field: conn.TokenField, env: tokenEnvName, ref: conn.TokenRef, defaultKey: "token"},
		{field: "spec.agentServerPasswordSecretRef", env: serverPasswordEnvName, ref: br.Spec.AgentServerPasswordSecretRef, defaultKey: "password"},
	}
	if j := class.Spec.Journal; j != nil && j.Type == multicavaxv1alpha1.JournalPostgres && j.Postgres != nil {
		refs = append(refs, secretRef{
			field:      fmt.Sprintf("MulticaAXBridgeClass %s spec.journal.postgres.urlSecretRef", class.Name),
			env:        postgresURLEnvName,
			ref:        j.Postgres.URLSecretRef,
			defaultKey: "url",
		})
	}
	return refs
}

// imageDefaults are the manager's fallback images.
type imageDefaults struct {
	Bridge string
	Task   string
}

// workerRender is everything the worker Deployment and config Secret carry.
type workerRender struct {
	BridgeImage string
	ConfigJSON  []byte
	Env         []corev1.EnvVar
	Hash        string
	// Runtimes are the runtimes the worker registers, sorted by profile.
	Runtimes []nativeRuntime
}

// nativeRuntime is a runtime the worker registers, with its daemon ID.
type nativeRuntime struct {
	multicaclient.NativeRuntime
	DaemonID string
}

// adoptResult is what a bridge serves, in worker config form.
type adoptResult struct {
	Profiles map[string]config.Profile
	Bindings map[string]config.Binding
	// Waiting names credentials whose agent is not resolved yet. They are
	// left out until it is: the agent may need this bridge's runtimes
	// registered first.
	Waiting []string
	// Conflicts names credentials left out because older ones cover the
	// same agent.
	Conflicts []string
}

func workerName(bridgeName string) string {
	return kube.SanitizeSecretName(workerAppName + "-" + bridgeName)
}

// credentialRoleName names the worker's Role and RoleBinding in a shared
// credential namespace. Namespaces hold no dots, so the "." keeps distinct
// namespace/bridge pairs apart.
func credentialRoleName(br *multicavaxv1alpha1.MulticaAXBridge) string {
	return kube.SanitizeSecretName(workerAppName + "-" + br.Namespace + "." + br.Name)
}

func configSecretName(bridgeName string) string {
	return kube.SanitizeSecretName(workerName(bridgeName) + "-config")
}

// deriveAtespace maps a workspace ID onto a lowercase RFC 1123 label. When
// sanitizing or truncating changes the ID, a short hash of the original is
// appended so distinct IDs never collapse onto one atespace.
func deriveAtespace(workspaceID string) string {
	const maxLabel = 63
	const hashLen = 8

	var b strings.Builder
	lastDash := false
	for _, r := range strings.ToLower(workspaceID) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	base := strings.Trim(b.String(), "-")

	suffix := ""
	if base != workspaceID || base == "" || len(base) > maxLabel {
		sum := sha256.Sum256([]byte(workspaceID))
		suffix = "-" + hex.EncodeToString(sum[:])[:hashLen]
	}
	if len(base)+len(suffix) > maxLabel {
		base = strings.TrimRight(base[:maxLabel-len(suffix)], "-")
	}
	if base == "" {
		base = "x"
	}
	return base + suffix
}

// bridgeAtespace is spec.atespace, or else derived from the recorded
// workspace ID.
func bridgeAtespace(br *multicavaxv1alpha1.MulticaAXBridge) string {
	if br.Spec.Atespace != "" {
		return br.Spec.Atespace
	}
	return deriveAtespace(br.Status.WorkspaceID)
}

// credentialNamespace is the namespace of the worker's egress credentials.
func credentialNamespace(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge) string {
	return cmp.Or(class.Spec.CredentialNamespace, br.Namespace)
}

const mebibyte = 1 << 20

// taskLimits converts spec.tasks.resources.limits into the worker's
// AX_TASK_MEMORY_MB and AX_TASK_CPU_MILLIS; zero means unset.
func taskLimits(tasks multicavaxv1alpha1.TasksSpec) (memoryMB, cpuMillis int64, err error) {
	if tasks.Resources == nil {
		return 0, 0, nil
	}
	for name, q := range tasks.Resources.Limits {
		switch name {
		case corev1.ResourceMemory:
			bytes := q.Value()
			if bytes <= 0 {
				return 0, 0, fmt.Errorf("spec.tasks.resources.limits.memory must be positive, got %s", q.String())
			}
			memoryMB = (bytes + mebibyte - 1) / mebibyte
			if memoryMB > math.MaxInt32 {
				return 0, 0, fmt.Errorf("spec.tasks.resources.limits.memory %s is too large", q.String())
			}
		case corev1.ResourceCPU:
			cpuMillis = q.MilliValue()
			if cpuMillis <= 0 || cpuMillis > 999999 {
				return 0, 0, fmt.Errorf("spec.tasks.resources.limits.cpu must be in (0, 999.999], got %s", q.String())
			}
		default:
			return 0, 0, fmt.Errorf("spec.tasks.resources.limits.%s is not supported (only cpu and memory)", name)
		}
	}
	return memoryMB, cpuMillis, nil
}

// renderEnv builds the worker environment. Optional values are rendered only
// when set so the worker's own defaults apply.
func renderEnv(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, conn *connection, taskImage string) ([]corev1.EnvVar, error) {
	cs := &class.Spec
	env := []corev1.EnvVar{
		{Name: "MULTICA_SERVER_URL", Value: conn.ServerURL},
		{Name: "MULTICA_WORKSPACE_ID", Value: br.Status.WorkspaceID},
		{Name: "AX_SERVER_ENDPOINT", Value: cs.AX.ServerEndpoint},
		{Name: "AX_ATESPACE", Value: bridgeAtespace(br)},
		{Name: "AX_TASK_IMAGE", Value: taskImage},
		{Name: "ATENET_ROUTER_ENDPOINT", Value: cs.Atenet.RouterEndpoint},
		{Name: "CREDENTIAL_NAMESPACE", Value: credentialNamespace(class, br)},
	}
	optional := func(name, value string) {
		if value != "" {
			env = append(env, corev1.EnvVar{Name: name, Value: value})
		}
	}
	positive := func(name string, value int64) {
		if value > 0 {
			optional(name, strconv.FormatInt(value, 10))
		}
	}
	duration := func(name, field string, d *metav1.Duration) error {
		if d == nil {
			return nil
		}
		if d.Duration <= 0 {
			return fmt.Errorf("%s must be positive, got %s", field, d.Duration)
		}
		optional(name, d.Duration.String())
		return nil
	}

	memoryMB, cpuMillis, err := taskLimits(cs.Tasks)
	if err != nil {
		return nil, err
	}
	optional("MULTICA_BRIDGE_NAME", br.Spec.BridgeName)
	positive("MAX_CONCURRENCY", int64(br.Spec.MaxConcurrency))
	positive("AX_TASK_MEMORY_MB", memoryMB)
	positive("AX_TASK_CPU_MILLIS", cpuMillis)
	if err := duration("AX_TASK_TTL", "spec.tasks.ttl", cs.Tasks.TTL); err != nil {
		return nil, err
	}
	if err := duration("AX_RUN_DEADLINE", "spec.tasks.runDeadline", cs.Tasks.RunDeadline); err != nil {
		return nil, err
	}
	caFile, certFile := cs.Atenet.RouterCAFile, cs.Atenet.RouterClientCertFile
	if podIdentity(class) {
		caFile = cmp.Or(caFile, routerTLSMountPath+"/ca.crt")
		certFile = cmp.Or(certFile, routerTLSMountPath+"/credential-bundle.pem")
	}
	optional("ATENET_ROUTER_CA_FILE", caFile)
	optional("ATENET_ROUTER_CLIENT_CERT_FILE", certFile)
	optional("ATENET_ROUTER_CLIENT_KEY_FILE", cs.Atenet.RouterClientKeyFile)
	optional("ATENET_ROUTER_SERVER_NAME", cs.Atenet.RouterServerName)
	if journalType(class) == multicavaxv1alpha1.JournalPostgres {
		optional("JOURNAL_BACKEND", "postgres")
	}
	journalPath := sqliteJournalPath(class)
	if journalPath != "" && path.Dir(path.Dir(journalPath)) == "/" {
		return nil, fmt.Errorf("spec.journal.sqlite.path %q needs at least three components: its directory's parent is the journal volume", journalPath)
	}
	optional("JOURNAL_PATH", journalPath)
	for _, s := range secretRefs(class, br, conn) {
		env = append(env, s.envVar())
	}
	return env, nil
}

// renderConfigJSON renders the worker config file. Maps marshal with sorted
// keys, so the output is byte-stable and so is the config hash.
func renderConfigJSON(adopted *adoptResult) ([]byte, error) {
	out, err := json.Marshal(struct {
		Profiles map[string]config.Profile `json:"provider_profiles"`
		Bindings map[string]config.Binding `json:"agent_bindings"`
	}{adopted.Profiles, adopted.Bindings})
	if err != nil {
		return nil, fmt.Errorf("render worker config: %w", err)
	}
	return out, nil
}

func hostAuth(c multicavaxv1alpha1.HostCredential) config.HostAuth {
	out := config.HostAuth{Header: c.Header, Prefix: c.Prefix}
	if c.SecretRef != nil {
		out.SecretName, out.SecretKey = c.SecretRef.Name, c.SecretRef.Key
	}
	return out
}

// The worker's harness, network profile and web tools values for the CRD enums.
var (
	wireHarness = map[multicavaxv1alpha1.Harness]string{
		multicavaxv1alpha1.HarnessOpenCode:   config.HarnessOpenCode,
		multicavaxv1alpha1.HarnessClaudeCode: config.HarnessClaudeCode,
		multicavaxv1alpha1.HarnessCodex:      config.HarnessCodex,
	}
	wireNetworkProfile = map[multicavaxv1alpha1.NetworkProfile]string{
		multicavaxv1alpha1.NetworkProfileDeveloper: config.NetworkProfileDeveloper,
		multicavaxv1alpha1.NetworkProfileLocked:    config.NetworkProfileLocked,
	}
	wireWebTools = map[multicavaxv1alpha1.WebTools]string{
		multicavaxv1alpha1.WebToolsBuiltin: config.WebToolsBuiltin,
		multicavaxv1alpha1.WebToolsOff:     config.WebToolsOff,
	}
)

func configProfileFromCR(p *multicavaxv1alpha1.MulticaAXProfile) config.Profile {
	out := config.Profile{
		// Unknown values pass through for the worker's loader to reject.
		Harness:           cmp.Or(wireHarness[p.Spec.Harness], string(p.Spec.Harness)),
		RuntimeName:       p.Spec.RuntimeName,
		TaskImage:         p.Spec.TaskImage,
		Model:             p.Spec.Model,
		Agents:            p.Spec.Agents,
		ModelProvider:     p.Spec.ModelProvider,
		ModelAuthHeader:   p.Spec.ModelAuthHeader,
		ModelAuthPrefix:   p.Spec.ModelAuthPrefix,
		MCPHosts:          p.Spec.MCPHosts,
		MCPLocal:          p.Spec.MCPLocal,
		MCPShareModelHost: p.Spec.MCPShareModelHost,
		Debug:             p.Spec.Debug,
		NetworkProfile:    cmp.Or(wireNetworkProfile[p.Spec.NetworkProfile], string(p.Spec.NetworkProfile)),
		AllowedHosts:      p.Spec.AllowedHosts,
		BlockedHosts:      p.Spec.BlockedHosts,
		WebTools:          cmp.Or(wireWebTools[p.Spec.WebTools], string(p.Spec.WebTools)),
	}
	// Unset keeps the worker's default git hosts; an empty list means none.
	if p.Spec.GitCredentials != nil {
		out.GitHosts = make([]string, 0, len(p.Spec.GitCredentials))
		for _, cred := range p.Spec.GitCredentials {
			out.GitHosts = append(out.GitHosts, cred.Host)
			if auth := hostAuth(cred); auth != (config.HostAuth{}) {
				if out.GitAuth == nil {
					out.GitAuth = map[string]config.HostAuth{}
				}
				out.GitAuth[cred.Host] = auth
			}
		}
	}
	if p.Spec.AgentConfig != nil {
		out.AgentConfig = json.RawMessage(p.Spec.AgentConfig.Raw)
	}
	if len(p.Spec.MCPServers) > 0 {
		out.MCPServers = make(map[string]config.MCPServer, len(p.Spec.MCPServers))
		for name, server := range p.Spec.MCPServers {
			out.MCPServers[name] = config.MCPServer{URL: server.URL}
		}
	}
	if len(p.Spec.MCPCredentials) > 0 {
		out.MCPAuth = make(map[string]config.HostAuth, len(p.Spec.MCPCredentials))
		for _, cred := range p.Spec.MCPCredentials {
			out.MCPAuth[cred.Host] = hostAuth(cred)
		}
	}
	for _, rule := range p.Spec.ExtraGatewayRules {
		out.ExtraGatewayRules = append(out.ExtraGatewayRules, json.RawMessage(rule.Raw))
	}
	return out
}

// configBindingFromCR renders agent credentials as a binding without a
// profile: the agent runs with the profile of the runtime it is bound to.
func configBindingFromCR(cr *multicavaxv1alpha1.MulticaAXAgentCredentials) config.Binding {
	var out config.Binding
	for _, cred := range cr.Spec.Credentials {
		auth := hostAuth(cred)
		out.Credentials = append(out.Credentials, config.HostCredential{
			Host:       cred.Host,
			Header:     auth.Header,
			Prefix:     auth.Prefix,
			SecretName: auth.SecretName,
			SecretKey:  auth.SecretKey,
		})
	}
	return out
}

// validateRendered runs the render through the worker's own config loader, so
// anything the worker would reject at startup fails the reconcile instead.
// Secret-backed variables get placeholders: their presence is what matters.
func validateRendered(env []corev1.EnvVar, configJSON []byte) (config.Config, error) {
	placeholders := map[string]string{
		tokenEnvName:          "placeholder",
		serverPasswordEnvName: "placeholder",
		postgresURLEnvName:    "postgres://placeholder",
	}
	pairs := make([]string, 0, len(env))
	for _, e := range env {
		value := e.Value
		if e.ValueFrom != nil {
			value = placeholders[e.Name]
		}
		pairs = append(pairs, e.Name+"="+value)
	}
	cfg, err := config.Load(pairs, configJSON)
	if err != nil {
		return config.Config{}, fmt.Errorf("rendered worker config is invalid: %w", err)
	}
	return cfg, nil
}

func writeField(h hash.Hash, parts ...string) {
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
}

// configHash covers the config JSON, the env, the image and a digest of the
// referenced Secrets' versions (so rotating a Secret rolls the worker).
func configHash(configJSON []byte, env []corev1.EnvVar, image, secretsDigest string) string {
	h := sha256.New()
	writeField(h, string(configJSON), image, secretsDigest)
	for _, e := range env {
		if ref := e.ValueFrom; ref != nil && ref.SecretKeyRef != nil {
			writeField(h, e.Name, "secret", ref.SecretKeyRef.Name, ref.SecretKeyRef.Key)
			continue
		}
		writeField(h, e.Name, e.Value)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// renderWorker renders the worker from its class, the bridge, its connection
// and what it serves, and validates it with the worker's config loader.
func renderWorker(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, conn *connection, adopted *adoptResult, defaults imageDefaults, secretsDigest string) (*workerRender, error) {
	taskImage := cmp.Or(class.Spec.Tasks.Image, defaults.Task)
	if taskImage == "" {
		return nil, fmt.Errorf("no AX task image: set spec.tasks.image on MulticaAXBridgeClass %s or the manager's -default-task-image", class.Name)
	}
	if !config.ValidDigest(taskImage) {
		return nil, fmt.Errorf("task image %q must be pinned by a sha256 digest (repository@sha256:<64 lowercase hex>): AX accepts no other form", taskImage)
	}
	bridgeImage := cmp.Or(class.Spec.Bridge.Image, defaults.Bridge)
	if bridgeImage == "" {
		return nil, fmt.Errorf("no worker image: set spec.bridge.image on MulticaAXBridgeClass %s or the manager's -bridge-image", class.Name)
	}
	configJSON, err := renderConfigJSON(adopted)
	if err != nil {
		return nil, err
	}
	env, err := renderEnv(class, br, conn, taskImage)
	if err != nil {
		return nil, err
	}
	cfg, err := validateRendered(env, configJSON)
	if err != nil {
		return nil, err
	}
	var runtimes []nativeRuntime
	for _, n := range multicaclient.NativeRuntimes(cfg) {
		runtimes = append(runtimes, nativeRuntime{
			NativeRuntime: n,
			DaemonID:      multicaclient.NativeDaemonID(cfg.Multica.WorkspaceID, cfg.Multica.BridgeName, n.Profile),
		})
	}
	return &workerRender{
		BridgeImage: bridgeImage,
		ConfigJSON:  configJSON,
		Env:         env,
		Hash:        configHash(configJSON, env, bridgeImage, secretsDigest),
		Runtimes:    runtimes,
	}, nil
}

// placeholderBridge and placeholderConnection stand in for a bridge when a
// class or profile is validated on its own.
func placeholderBridge() *multicavaxv1alpha1.MulticaAXBridge {
	return &multicavaxv1alpha1.MulticaAXBridge{
		ObjectMeta: metav1.ObjectMeta{Name: "validate", Namespace: "validate"},
		Spec: multicavaxv1alpha1.MulticaAXBridgeSpec{
			AgentServerPasswordSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "validate"},
		},
		Status: multicavaxv1alpha1.MulticaAXBridgeStatus{WorkspaceID: "validate"},
	}
}

func placeholderConnection() *connection {
	return standaloneConnection(&multicavaxv1alpha1.StandaloneConnection{
		ServerURL:      "https://multica.invalid",
		TokenSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "validate"},
	})
}

// placeholderClass stands in for a class when a profile is validated on its
// own.
func placeholderClass() *multicavaxv1alpha1.MulticaAXBridgeClass {
	return &multicavaxv1alpha1.MulticaAXBridgeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "validate"},
		Spec: multicavaxv1alpha1.MulticaAXBridgeClassSpec{
			AX:     multicavaxv1alpha1.AXSpec{ServerEndpoint: "ax.invalid:443"},
			Atenet: multicavaxv1alpha1.AtenetSpec{RouterEndpoint: "https://router.invalid"},
			Tasks:  multicavaxv1alpha1.TasksSpec{Image: "task.invalid@sha256:" + strings.Repeat("0", 64)},
			Bridge: multicavaxv1alpha1.BridgeSpec{Image: "bridge.invalid"},
		},
	}
}

// validateClass checks a class on its own: it renders a placeholder bridge
// with a placeholder profile through the worker's loader.
func validateClass(class *multicavaxv1alpha1.MulticaAXBridgeClass, defaults imageDefaults) error {
	adopted := &adoptResult{Profiles: map[string]config.Profile{"validate": {Model: "validate/model"}}}
	_, err := renderWorker(class, placeholderBridge(), placeholderConnection(), adopted, defaults, "")
	return err
}

// validateProfile checks a profile on its own, as the only profile of a
// placeholder bridge and class.
func validateProfile(p *multicavaxv1alpha1.MulticaAXProfile) error {
	adopted := &adoptResult{Profiles: map[string]config.Profile{p.Name: configProfileFromCR(p)}}
	_, err := renderWorker(placeholderClass(), placeholderBridge(), placeholderConnection(), adopted, imageDefaults{}, "")
	return err
}

// bridgeLabel carries the name of the bridge an object belongs to.
const bridgeLabel = "multica-ax.dev/bridge"

// legacyBridgeLabel is bridgeLabel's name before the rename; objects carrying
// it are adopted and relabelled.
const legacyBridgeLabel = "multica-ax.dev/runtime"

func managedLabels(bridgeName string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       workerAppName,
		"app.kubernetes.io/instance":   bridgeName,
		"app.kubernetes.io/managed-by": "multica-ax-operator",
		bridgeLabel:                    bridgeName,
	}
}

func httpProbe(path string, period, failures int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{Path: path, Port: intstr.FromString("http")},
		},
		PeriodSeconds:    period,
		FailureThreshold: failures,
	}
}

// journalType is the class's journal backend, SQLite by default.
func journalType(class *multicavaxv1alpha1.MulticaAXBridgeClass) multicavaxv1alpha1.JournalType {
	if j := class.Spec.Journal; j != nil && j.Type != "" {
		return j.Type
	}
	return multicavaxv1alpha1.JournalSQLite
}

// sqliteJournalPath is the worker's sqlite journal path, or "" for the
// postgres journal. The default sits one directory below the volume.
func sqliteJournalPath(class *multicavaxv1alpha1.MulticaAXBridgeClass) string {
	if journalType(class) != multicavaxv1alpha1.JournalSQLite {
		return ""
	}
	custom := ""
	if j := class.Spec.Journal; j != nil && j.SQLite != nil {
		custom = j.SQLite.Path
	}
	return cmp.Or(custom, path.Dir(config.DefaultJournalPath)+"/journal/journal.db")
}

// podIdentity reports whether the worker mounts its pod identity certificate.
func podIdentity(class *multicavaxv1alpha1.MulticaAXBridgeClass) bool {
	return class.Spec.Atenet.PodIdentity == nil || *class.Spec.Atenet.PodIdentity
}

// workerResources is spec.bridge.resources, or the bridge chart's defaults.
func workerResources(class *multicavaxv1alpha1.MulticaAXBridgeClass) corev1.ResourceRequirements {
	if r := class.Spec.Bridge.Resources; r != nil {
		return *r
	}
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("512Mi")},
	}
}

func desiredDeployment(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, render *workerRender) *appsv1.Deployment {
	podLabels := map[string]string{
		"app.kubernetes.io/name":     workerAppName,
		"app.kubernetes.io/instance": br.Name,
	}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      workerName(br.Name),
			Namespace: br.Namespace,
			Labels:    managedLabels(br.Name),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(1)),
			// The journal volume is single-writer; a surge pod would contend for it.
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Selector: &metav1.LabelSelector{MatchLabels: podLabels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: new(int64(1200)),
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot:   new(true),
						RunAsUser:      new(int64(65532)),
						RunAsGroup:     new(int64(65532)),
						FSGroup:        new(int64(65532)),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:           "bridge",
						Image:          render.BridgeImage,
						Args:           []string{"--config", configMountPath + "/" + configFileName},
						Env:            render.Env,
						Ports:          []corev1.ContainerPort{{Name: "http", ContainerPort: 8085, Protocol: corev1.ProtocolTCP}},
						Resources:      workerResources(class),
						ReadinessProbe: httpProbe("/readyz", 10, 3),
						LivenessProbe:  httpProbe("/healthz", 30, 3),
						StartupProbe:   httpProbe("/healthz", 10, 30),
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							ReadOnlyRootFilesystem:   new(true),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						},
						VolumeMounts: []corev1.VolumeMount{
							{Name: "config", MountPath: configMountPath, ReadOnly: true},
							{Name: "tmp", MountPath: "/tmp"},
						},
					}},
					Volumes: []corev1.Volume{
						{Name: "config", VolumeSource: corev1.VolumeSource{
							Secret: &corev1.SecretVolumeSource{SecretName: configSecretName(br.Name)},
						}},
						{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
					},
				},
			},
		},
	}
	pod := &dep.Spec.Template.Spec
	pod.ServiceAccountName = workerName(br.Name)
	if p := sqliteJournalPath(class); p != "" {
		// The image's filesystem is not writable by the worker, and the worker
		// must own the journal directory, so it creates it inside the volume.
		// Prefer the postgres journal where runs must survive rescheduling.
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: "journal", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
		pod.Containers[0].VolumeMounts = append(pod.Containers[0].VolumeMounts, corev1.VolumeMount{
			Name: "journal", MountPath: path.Dir(path.Dir(p)),
		})
	}
	if podIdentity(class) {
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: "atenet-router-tls", VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
				{ClusterTrustBundle: &corev1.ClusterTrustBundleProjection{
					SignerName:    new("servicedns.podcert.ate.dev/identity"),
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"podcert.ate.dev/canarying": "live"}},
					Path:          "ca.crt",
				}},
				{PodCertificate: &corev1.PodCertificateProjection{
					SignerName:           "podidentity.podcert.ate.dev/identity",
					KeyType:              "ECDSAP256",
					CredentialBundlePath: "credential-bundle.pem",
				}},
			}},
		}})
		pod.Containers[0].VolumeMounts = append(pod.Containers[0].VolumeMounts,
			corev1.VolumeMount{Name: "atenet-router-tls", MountPath: routerTLSMountPath, ReadOnly: true})
	}
	dep.Spec.Template.Annotations = map[string]string{configHashAnnotation: templateHash(render, &dep.Spec.Template)}
	return dep
}

// templateHash extends the render hash with the pod template as rendered, so
// an operator upgrade that changes the template rolls the worker and
// ensureWorker can compare templates without being fooled by API defaulting.
func templateHash(render *workerRender, template *corev1.PodTemplateSpec) string {
	encoded, err := json.Marshal(template)
	if err != nil {
		// The template holds only plain API types; marshaling cannot fail.
		panic(fmt.Sprintf("marshal pod template: %v", err))
	}
	h := sha256.New()
	writeField(h, render.Hash, string(encoded))
	return hex.EncodeToString(h.Sum(nil))
}
