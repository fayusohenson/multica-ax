// Package controller implements the multica-ax operator: it renders each
// bridge's worker Deployment and config Secret and, beyond the Kubernetes API,
// only sets the visibility of its Multica runtimes or, in managed mode,
// declares them as multica-operator.dev MulticaRuntimes. It holds no run
// state.
package controller

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"math"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/agentapi"
	"github.com/fayusohenson/multica-ax/internal/config"
	"github.com/fayusohenson/multica-ax/internal/identity"
	"github.com/fayusohenson/multica-ax/internal/workerpod"
)

const (
	workerAppName          = "multica-ax"
	templateHashAnnotation = "multica-ax.dev/template-hash"

	tokenEnvName          = config.EnvToken
	serverPasswordEnvName = config.EnvAgentServerPassword
	postgresURLEnvName    = config.EnvJournalPostgresURL
)

type secretRef struct {
	field      string
	env        string
	ref        multicavaxv1alpha1.SecretKeySelector
	defaultKey string
	// placeholder stands in for the value when the render is validated.
	placeholder string
}

func (s secretRef) key() string {
	if s.ref.Key != "" {
		return s.ref.Key
	}
	return s.defaultKey
}

// envVar reads the referenced key, or for a remote worker the operator's copy
// keyed by the env var name.
func (s secretRef) envVar(p workerPlacement) corev1.EnvVar {
	name, key := s.ref.Name, s.key()
	if p.Remote {
		name, key = p.Name, s.env
	}
	return corev1.EnvVar{Name: s.env, ValueFrom: &corev1.EnvVarSource{
		SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: name},
			Key:                  key,
		},
	}}
}

// connection comes from spec.standalone or spec.managed.
type connection struct {
	ServerURL string
	// ServerURLField and TokenField name the URL's and the token Secret's
	// source, for messages.
	ServerURLField string
	TokenField     string
	TokenRef       multicavaxv1alpha1.SecretKeySelector
	// WorkspaceID empty reads the token Secret.
	WorkspaceID string
	// RuntimeRefs are the MulticaToken's serverRef or accountRef and
	// workspaceRef, copied into each MulticaRuntime; nil when standalone.
	RuntimeRefs map[string]any
}

func standaloneConnection(s *multicavaxv1alpha1.StandaloneConnection) *connection {
	return &connection{
		ServerURL:      s.ServerURL,
		ServerURLField: "spec.standalone.serverURL",
		TokenField:     "spec.standalone.tokenSecretRef",
		TokenRef:       s.TokenSecretRef,
		WorkspaceID:    s.WorkspaceID,
	}
}

// secretRefs are all read from the bridge's namespace, including the class's
// journal DSN, and copied for a remote worker.
func secretRefs(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, conn *connection) []secretRef {
	refs := []secretRef{
		{field: conn.TokenField, env: tokenEnvName, ref: conn.TokenRef, defaultKey: "token", placeholder: "placeholder"},
		{field: "spec.agentServerPasswordSecretRef", env: serverPasswordEnvName, ref: br.Spec.AgentServerPasswordSecretRef, defaultKey: "password", placeholder: "placeholder"},
	}
	if j := class.Spec.Journal; j != nil && j.Type == multicavaxv1alpha1.JournalPostgres && j.Postgres != nil {
		refs = append(refs, secretRef{
			field:       fmt.Sprintf("MulticaAXBridgeClass %s spec.journal.postgres.urlSecretRef", class.Name),
			env:         postgresURLEnvName,
			ref:         j.Postgres.URLSecretRef,
			defaultKey:  "url",
			placeholder: "postgres://placeholder",
		})
	}
	return refs
}

type imageDefaults struct {
	Bridge string
	Task   string
}

type workerRender struct {
	BridgeImage   string
	ConfigJSON    []byte
	Env           []corev1.EnvVar
	SecretsDigest string
	Runtimes      []nativeRuntime
	Config        config.Config
}

type nativeRuntime struct {
	Profile  string
	Harness  string
	Provider string
	DaemonID string
}

type renderInputs struct {
	Class     *multicavaxv1alpha1.MulticaAXBridgeClass
	Bridge    *multicavaxv1alpha1.MulticaAXBridge
	Conn      *connection
	Admission admission
	// status.workspaceID records WorkspaceID only once the worker is ensured.
	WorkspaceID   string
	Adopted       *adoptResult
	SecretsDigest string
}

type adoptResult struct {
	Profiles  map[string]config.Profile
	Endpoints map[string]config.ModelEndpoint
	Bindings  map[string]config.Binding
	// Rejected profiles keep their MulticaRuntimes.
	Rejected map[string]string
	Missing  []string
	// Waiting credentials are left out until their agent resolves: it may
	// need this bridge's runtimes registered first.
	Waiting []string
	// Conflicts are left out because older credentials cover the same agent.
	Conflicts  []string
	NotAllowed []string
}

func workerName(bridgeName string) string {
	return config.SanitizeSecretName(workerAppName + "-" + bridgeName)
}

// spiffeTrustDomain is fixed by Substrate.
const spiffeTrustDomain = "cluster.local"

type workerPlacement struct {
	Namespace string
	Name      string
	// Remote objects cannot be owned by the bridge.
	Remote bool
}

func placement(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge) workerPlacement {
	ns := cmp.Or(class.Spec.WorkerNamespace, br.Namespace)
	if ns == br.Namespace {
		return workerPlacement{Namespace: ns, Name: workerName(br.Name)}
	}
	return workerPlacement{Namespace: ns, Name: remoteWorkerName(br), Remote: true}
}

const maxLabel = 63

// remoteWorkerName always ends in a hash: the readable part alone is
// ambiguous (a/b-x and a-b/x).
func remoteWorkerName(br *multicavaxv1alpha1.MulticaAXBridge) string {
	return identity.ShortName(workerAppName+"-"+br.Namespace+"-"+br.Name, identity.HashSuffix(br.Namespace+"/"+br.Name), maxLabel, "-.")
}

func (p workerPlacement) configSecret() string { return configSecretName(p.Name) }

func (p workerPlacement) location() types.NamespacedName {
	return types.NamespacedName{Namespace: p.Namespace, Name: p.Name}
}

func (p workerPlacement) spiffeID() string {
	return "spiffe://" + spiffeTrustDomain + "/ns/" + p.Namespace + "/sa/" + p.Name
}

// credentialRoleName in another namespace is named after the bridge's
// namespace too, relying on namespaces holding no dots to keep distinct
// namespace/bridge pairs apart.
func credentialRoleName(br *multicavaxv1alpha1.MulticaAXBridge, namespace string) string {
	if namespace == br.Namespace {
		return workerName(br.Name)
	}
	return config.SanitizeSecretName(workerAppName + "-" + br.Namespace + "." + br.Name)
}

func configSecretName(worker string) string {
	return config.SanitizeSecretName(worker + "-config")
}

func labelChars(s string) string {
	var b strings.Builder
	lastDash := false
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

// deriveAtespace appends a hash when sanitizing changes the ID, so distinct
// IDs never collapse onto one atespace.
func deriveAtespace(workspaceID string) string {
	base := labelChars(workspaceID)

	suffix := ""
	if base != workspaceID || base == "" || len(base) > maxLabel {
		suffix = identity.HashSuffix(workspaceID)
	}
	return identity.ShortName(base, suffix, maxLabel, "-")
}

func bridgeAtespace(br *multicavaxv1alpha1.MulticaAXBridge, workspaceID string) string {
	if br.Spec.Atespace != "" {
		return br.Spec.Atespace
	}
	return deriveAtespace(workspaceID)
}

func credentialNamespace(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge) string {
	return cmp.Or(class.Spec.CredentialNamespace, br.Namespace)
}

const mebibyte = 1 << 20

// taskLimits returns zero for unset.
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
		}
	}
	return memoryMB, cpuMillis, nil
}

// renderEnv renders optional values only when set so the worker's own
// defaults apply.
func renderEnv(in renderInputs, refs []secretRef, taskImage string) ([]corev1.EnvVar, error) {
	cs, br, credNS := &in.Class.Spec, in.Bridge, in.Admission.CredentialNamespace
	env := []corev1.EnvVar{
		{Name: config.EnvServerURL, Value: in.Conn.ServerURL},
		{Name: config.EnvWorkspaceID, Value: in.WorkspaceID},
		{Name: config.EnvAXServerEndpoint, Value: cs.AX.ServerEndpoint},
		{Name: config.EnvAXAtespace, Value: bridgeAtespace(br, in.WorkspaceID)},
		{Name: config.EnvAXTaskImage, Value: taskImage},
		{Name: config.EnvRouterEndpoint, Value: cs.Atenet.RouterEndpoint},
		{Name: config.EnvCredentialNamespace, Value: credNS},
	}
	if credNS != br.Namespace {
		env = append(env, corev1.EnvVar{Name: config.EnvBridgeNamespace, Value: br.Namespace})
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
	optional(config.EnvBridgeName, br.Spec.BridgeName)
	positive(config.EnvMaxConcurrency, int64(br.Spec.MaxConcurrency))
	positive(config.EnvAXTaskMemoryMB, memoryMB)
	positive(config.EnvAXTaskCPUMillis, cpuMillis)
	if err := duration(config.EnvAXTaskTTL, "spec.tasks.ttl", cs.Tasks.TTL); err != nil {
		return nil, err
	}
	if err := duration(config.EnvAXRunDeadline, "spec.tasks.runDeadline", cs.Tasks.RunDeadline); err != nil {
		return nil, err
	}
	caFile, certFile := cs.Atenet.RouterCAFile, cs.Atenet.RouterClientCertFile
	if podIdentity(in.Class) {
		caFile = cmp.Or(caFile, workerpod.RouterTLSMountPath+"/"+workerpod.RouterCAFile)
		certFile = cmp.Or(certFile, workerpod.RouterTLSMountPath+"/"+workerpod.RouterCertBundle)
	}
	optional(config.EnvRouterCAFile, caFile)
	optional(config.EnvRouterClientCertFile, certFile)
	optional(config.EnvRouterClientKeyFile, cs.Atenet.RouterClientKeyFile)
	optional(config.EnvRouterServerName, cs.Atenet.RouterServerName)
	if journalType(in.Class) == multicavaxv1alpha1.JournalPostgres {
		optional(config.EnvJournalBackend, "postgres")
	}
	for _, s := range refs {
		env = append(env, s.envVar(in.Admission.Placement))
	}
	return env, nil
}

// renderConfigJSON relies on maps marshaling with sorted keys to keep the
// config hash stable.
func renderConfigJSON(adopted *adoptResult) ([]byte, error) {
	out, err := json.Marshal(struct {
		Endpoints map[string]config.ModelEndpoint `json:"model_endpoints"`
		Profiles  map[string]config.Profile       `json:"provider_profiles"`
		Bindings  map[string]config.Binding       `json:"agent_bindings"`
	}{adopted.Endpoints, adopted.Profiles, adopted.Bindings})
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

var (
	wireHarness = map[multicavaxv1alpha1.Harness]string{
		multicavaxv1alpha1.HarnessOpenCode:   agentapi.HarnessOpenCode,
		multicavaxv1alpha1.HarnessClaudeCode: agentapi.HarnessClaudeCode,
		multicavaxv1alpha1.HarnessCodex:      agentapi.HarnessCodex,
	}
	wireEndpointType = map[multicavaxv1alpha1.ModelEndpointType]string{
		multicavaxv1alpha1.ModelEndpointAnthropic:       agentapi.EndpointAnthropic,
		multicavaxv1alpha1.ModelEndpointOpenAIResponses: agentapi.EndpointOpenAIResponses,
		multicavaxv1alpha1.ModelEndpointOpenAIChat:      agentapi.EndpointOpenAIChat,
		multicavaxv1alpha1.ModelEndpointGoogle:          agentapi.EndpointGoogle,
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

var crHarness = func() map[string]multicavaxv1alpha1.Harness {
	out := map[string]multicavaxv1alpha1.Harness{}
	for k, v := range wireHarness {
		out[v] = k
	}
	return out
}()

func wireHarnesses(harnesses []multicavaxv1alpha1.Harness) []string {
	var out []string
	for _, h := range harnesses {
		out = append(out, wireHarness[h])
	}
	return out
}

func configProfileFromCR(p *multicavaxv1alpha1.MulticaAXProfile) config.Profile {
	out := config.Profile{
		DisplayName:       p.Spec.DisplayName,
		TaskImage:         p.Spec.TaskImage,
		DefaultModel:      p.Spec.DefaultModel,
		Agents:            p.Spec.Agents,
		MCPHosts:          p.Spec.MCPHosts,
		MCPLocal:          p.Spec.MCPLocal,
		MCPShareModelHost: p.Spec.MCPShareModelHost,
		Debug:             p.Spec.Debug,
		NetworkProfile:    wireNetworkProfile[p.Spec.NetworkProfile],
		AllowedHosts:      p.Spec.AllowedHosts,
		BlockedHosts:      p.Spec.BlockedHosts,
		WebTools:          wireWebTools[p.Spec.WebTools],
		Harnesses:         wireHarnesses(p.Spec.Harnesses),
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
	for _, ref := range p.Spec.ModelEndpoints {
		out.ModelEndpoints = append(out.ModelEndpoints, ref.Name)
	}
	if len(p.Spec.DefaultModels) > 0 {
		out.DefaultModels = make(map[string]string, len(p.Spec.DefaultModels))
		for h, model := range p.Spec.DefaultModels {
			out.DefaultModels[wireHarness[h]] = model
		}
	}
	if ac := p.Spec.AgentConfig; ac != nil {
		for harness, fragment := range map[string]*apiextensionsv1.JSON{agentapi.HarnessOpenCode: ac.OpenCode, agentapi.HarnessClaudeCode: ac.ClaudeCode} {
			if fragment == nil {
				continue
			}
			if out.AgentConfig == nil {
				out.AgentConfig = map[string]json.RawMessage{}
			}
			out.AgentConfig[harness] = json.RawMessage(fragment.Raw)
		}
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

func configEndpointFromCR(e *multicavaxv1alpha1.MulticaAXModelEndpoint) config.ModelEndpoint {
	out := config.ModelEndpoint{
		Type:    wireEndpointType[e.Spec.Type],
		BaseURL: e.Spec.BaseURL,
		Auth:    config.EndpointAuth{Header: e.Spec.Auth.Header, Prefix: e.Spec.Auth.Prefix},
		Include: e.Spec.Include,
	}
	if ref := e.Spec.Auth.SecretRef; ref != nil {
		out.Auth.SecretName, out.Auth.SecretKey = ref.Name, ref.Key
	}
	for _, m := range e.Spec.Models {
		out.Models = append(out.Models, config.EndpointModel{ID: m.ID, Label: m.Label})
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
func validateRendered(env []corev1.EnvVar, refs []secretRef, configJSON []byte) (config.Config, error) {
	pairs := make([]string, 0, len(env))
	for _, e := range env {
		if e.ValueFrom == nil {
			pairs = append(pairs, e.Name+"="+e.Value)
		}
	}
	for _, s := range refs {
		pairs = append(pairs, s.env+"="+s.placeholder)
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

func renderWorker(in renderInputs, defaults imageDefaults) (*workerRender, error) {
	class := in.Class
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
	configJSON, err := renderConfigJSON(in.Adopted)
	if err != nil {
		return nil, err
	}
	refs := secretRefs(class, in.Bridge, in.Conn)
	env, err := renderEnv(in, refs, taskImage)
	if err != nil {
		return nil, err
	}
	cfg, err := validateRendered(env, refs, configJSON)
	if err != nil {
		return nil, err
	}
	var runtimes []nativeRuntime
	for _, host := range cfg.Hosts() {
		for _, n := range host.Runtimes {
			runtimes = append(runtimes, nativeRuntime{Profile: host.Profile, Harness: n.Harness, Provider: n.Provider, DaemonID: host.DaemonID})
		}
	}
	return &workerRender{
		BridgeImage:   bridgeImage,
		ConfigJSON:    configJSON,
		Env:           env,
		SecretsDigest: in.SecretsDigest,
		Runtimes:      runtimes,
		Config:        cfg,
	}, nil
}

// renderPlaceholder checks a class, profile or endpoint on its own. A nil
// class stands for one whose credential namespace is credNS.
func renderPlaceholder(class *multicavaxv1alpha1.MulticaAXBridgeClass, credNS string, adopted *adoptResult, defaults imageDefaults) (*workerRender, error) {
	if class == nil {
		class = &multicavaxv1alpha1.MulticaAXBridgeClass{
			ObjectMeta: metav1.ObjectMeta{Name: "validate"},
			Spec: multicavaxv1alpha1.MulticaAXBridgeClassSpec{
				CredentialNamespace: credNS,
				AX:                  multicavaxv1alpha1.AXSpec{ServerEndpoint: "ax.invalid:443"},
				Atenet:              multicavaxv1alpha1.AtenetSpec{RouterEndpoint: "https://router.invalid"},
				Tasks:               multicavaxv1alpha1.TasksSpec{Image: "task.invalid@sha256:" + strings.Repeat("0", 64)},
				Bridge:              multicavaxv1alpha1.BridgeSpec{Image: "bridge.invalid"},
			},
		}
	}
	br := &multicavaxv1alpha1.MulticaAXBridge{
		ObjectMeta: metav1.ObjectMeta{Name: "validate", Namespace: "validate"},
		Spec: multicavaxv1alpha1.MulticaAXBridgeSpec{
			AgentServerPasswordSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "validate"},
		},
	}
	conn := standaloneConnection(&multicavaxv1alpha1.StandaloneConnection{
		ServerURL:      "https://multica.invalid",
		TokenSecretRef: multicavaxv1alpha1.SecretKeySelector{Name: "validate"},
	})
	return renderWorker(renderInputs{
		Class:       class,
		Bridge:      br,
		Conn:        conn,
		Admission:   admission{Placement: placement(class, br), CredentialNamespace: credentialNamespace(class, br)},
		WorkspaceID: "validate",
		Adopted:     adopted,
	}, defaults)
}

// anyEndpointHarnesses keeps a class or endpoint validated under it from
// being held to one harness's limits.
func anyEndpointHarnesses() []string {
	for _, h := range agentapi.Harnesses() {
		if caps, _ := agentapi.HarnessCapabilities(h); caps.AcceptsAnyEndpoint() {
			return []string{h}
		}
	}
	return nil
}

func placeholderProfile(name string, endpoint config.ModelEndpoint) *adoptResult {
	return &adoptResult{
		Profiles:  map[string]config.Profile{"validate": {ModelEndpoints: []string{name}, Harnesses: anyEndpointHarnesses()}},
		Endpoints: map[string]config.ModelEndpoint{name: endpoint},
	}
}

func validateClass(class *multicavaxv1alpha1.MulticaAXBridgeClass, defaults imageDefaults, watchNamespace string) error {
	endpoint := config.ModelEndpoint{Type: agentapi.EndpointTypes()[0], Models: []config.EndpointModel{{ID: "validate"}}}
	if _, err := renderPlaceholder(class, "", placeholderProfile("validate", endpoint), defaults); err != nil {
		return err
	}
	if _, err := namespaceSelector(class); err != nil {
		return err
	}
	return cmp.Or(checkWorkerNamespace(class, watchNamespace), checkSharedCredentials(class))
}

func validateProfile(p *multicavaxv1alpha1.MulticaAXProfile, endpoints map[string]*multicavaxv1alpha1.MulticaAXModelEndpoint, credNS string) (config.Config, error) {
	adopted := &adoptResult{
		Profiles:  map[string]config.Profile{p.Name: configProfileFromCR(p)},
		Endpoints: map[string]config.ModelEndpoint{},
	}
	for _, ref := range p.Spec.ModelEndpoints {
		e, ok := endpoints[ref.Name]
		if !ok {
			return config.Config{}, conditionErrorf(multicavaxv1alpha1.ReasonEndpointUnavailable,
				"spec.modelEndpoints names MulticaAXModelEndpoint %q, which does not exist in namespace %q", ref.Name, p.Namespace)
		}
		adopted.Endpoints[ref.Name] = configEndpointFromCR(e)
	}
	render, err := renderPlaceholder(nil, credNS, adopted, imageDefaults{})
	if err != nil {
		return config.Config{}, err
	}
	return render.Config, nil
}

func validateEndpoint(e *multicavaxv1alpha1.MulticaAXModelEndpoint) error {
	_, err := renderPlaceholder(nil, "", placeholderProfile(e.Name, configEndpointFromCR(e)), imageDefaults{})
	return err
}

const bridgeLabel = "multica-ax.dev/bridge"

// bridgeNamespaceLabel marks objects outside the bridge's namespace, which
// cannot have an owner reference to it.
const bridgeNamespaceLabel = "multica-ax.dev/bridge-namespace"

func managedLabels(bridgeName string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":     workerAppName,
		"app.kubernetes.io/instance": bridgeName,
		workerpod.ManagedByLabel:     workerpod.ManagedBy,
		bridgeLabel:                  bridgeName,
	}
}

func ownedLabels(br *multicavaxv1alpha1.MulticaAXBridge, namespace string) map[string]string {
	labels := managedLabels(br.Name)
	if namespace != br.Namespace {
		labels[bridgeNamespaceLabel] = br.Namespace
	}
	return labels
}

func httpProbe(p workerpod.Probe) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{Path: p.Path, Port: intstr.FromString("http")},
		},
		PeriodSeconds:    p.PeriodSeconds,
		FailureThreshold: p.FailureThreshold,
	}
}

func journalType(class *multicavaxv1alpha1.MulticaAXBridgeClass) multicavaxv1alpha1.JournalType {
	if j := class.Spec.Journal; j != nil && j.Type != "" {
		return j.Type
	}
	return multicavaxv1alpha1.JournalSQLite
}

const defaultJournalSize = "5Gi"

func journalClaimName(worker string) string {
	return config.SanitizeSecretName(worker + "-journal")
}

// desiredJournalClaim is nil for the postgres journal.
func desiredJournalClaim(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, p workerPlacement) *corev1.PersistentVolumeClaim {
	if journalType(class) != multicavaxv1alpha1.JournalSQLite {
		return nil
	}
	size, storageClass := resource.MustParse(defaultJournalSize), ""
	if j := class.Spec.Journal; j != nil && j.SQLite != nil {
		if j.SQLite.Size != nil {
			size = *j.SQLite.Size
		}
		storageClass = j.SQLite.StorageClassName
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: journalClaimName(p.Name), Namespace: p.Namespace, Labels: ownedLabels(br, p.Namespace)},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: size}},
		},
	}
	if storageClass != "" {
		pvc.Spec.StorageClassName = &storageClass
	}
	return pvc
}

func podIdentity(class *multicavaxv1alpha1.MulticaAXBridgeClass) bool {
	return class.Spec.Atenet.PodIdentity == nil || *class.Spec.Atenet.PodIdentity
}

func workerResources(class *multicavaxv1alpha1.MulticaAXBridgeClass) corev1.ResourceRequirements {
	if r := class.Spec.Bridge.Resources; r != nil {
		return *r
	}
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(workerpod.CPURequest), corev1.ResourceMemory: resource.MustParse(workerpod.MemoryRequest)},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(workerpod.CPULimit), corev1.ResourceMemory: resource.MustParse(workerpod.MemoryLimit)},
	}
}

func desiredDeployment(class *multicavaxv1alpha1.MulticaAXBridgeClass, br *multicavaxv1alpha1.MulticaAXBridge, p workerPlacement, render *workerRender) *appsv1.Deployment {
	podLabels := map[string]string{
		"app.kubernetes.io/name":     workerAppName,
		"app.kubernetes.io/instance": br.Name,
	}
	if p.Remote {
		// Same-named bridges of different namespaces share the worker namespace;
		// their selectors must not overlap.
		podLabels[bridgeNamespaceLabel] = br.Namespace
	}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      p.Name,
			Namespace: p.Namespace,
			Labels:    ownedLabels(br, p.Namespace),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(1)),
			// The journal claim is ReadWriteOnce and single-writer; a surge pod
			// would contend for it.
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Selector: &metav1.LabelSelector{MatchLabels: podLabels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: new(int64(workerpod.TerminationGracePeriod.Seconds())),
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot:   new(true),
						RunAsUser:      new(int64(workerpod.UID)),
						RunAsGroup:     new(int64(workerpod.UID)),
						FSGroup:        new(int64(workerpod.UID)),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:      workerContainer,
						Image:     render.BridgeImage,
						Args:      []string{"--config", workerpod.ConfigDir + "/" + workerpod.ConfigFile},
						Env:       render.Env,
						Ports:     []corev1.ContainerPort{{Name: "http", ContainerPort: workerpod.HealthPort, Protocol: corev1.ProtocolTCP}},
						Resources: workerResources(class),
						// A crash-looping worker's last log lines then reach the
						// pod status, where the reconciler can report them.
						TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
						ReadinessProbe:           httpProbe(workerpod.ReadinessProbe),
						LivenessProbe:            httpProbe(workerpod.LivenessProbe),
						StartupProbe:             httpProbe(workerpod.StartupProbe),
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							ReadOnlyRootFilesystem:   new(true),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						},
						VolumeMounts: []corev1.VolumeMount{
							{Name: "config", MountPath: workerpod.ConfigDir, ReadOnly: true},
							{Name: "tmp", MountPath: "/tmp"},
						},
					}},
					Volumes: []corev1.Volume{
						{Name: "config", VolumeSource: corev1.VolumeSource{
							Secret: &corev1.SecretVolumeSource{SecretName: p.configSecret()},
						}},
						{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
					},
				},
			},
		},
	}
	pod := &dep.Spec.Template.Spec
	pod.ServiceAccountName = p.Name
	if journalType(class) == multicavaxv1alpha1.JournalSQLite {
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: "journal", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: journalClaimName(p.Name)},
		}})
		pod.Containers[0].VolumeMounts = append(pod.Containers[0].VolumeMounts, corev1.VolumeMount{
			Name: "journal", MountPath: workerpod.JournalVolumeDir,
		})
	}
	if podIdentity(class) {
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: "atenet-router-tls", VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
				{ClusterTrustBundle: &corev1.ClusterTrustBundleProjection{
					SignerName:    new(workerpod.RouterCASigner),
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{workerpod.RouterCALabel: workerpod.RouterCALabelValue}},
					Path:          workerpod.RouterCAFile,
				}},
				{PodCertificate: &corev1.PodCertificateProjection{
					SignerName:           workerpod.RouterCertSigner,
					KeyType:              workerpod.RouterCertKeyType,
					CredentialBundlePath: workerpod.RouterCertBundle,
				}},
			}},
		}})
		pod.Containers[0].VolumeMounts = append(pod.Containers[0].VolumeMounts,
			corev1.VolumeMount{Name: "atenet-router-tls", MountPath: workerpod.RouterTLSMountPath, ReadOnly: true})
	}
	dep.Spec.Template.Annotations = map[string]string{templateHashAnnotation: templateHash(render, &dep.Spec.Template)}
	return dep
}

// templateHash covers the pod template as rendered, the config and the
// referenced Secrets' versions, so any change rolls the worker and
// ensureWorker can compare templates without being fooled by API defaulting.
func templateHash(render *workerRender, template *corev1.PodTemplateSpec) string {
	encoded, err := json.Marshal(template)
	if err != nil {
		// The template holds only plain API types; marshaling cannot fail.
		panic(fmt.Sprintf("marshal pod template: %v", err))
	}
	h := sha256.New()
	writeField(h, string(encoded), string(render.ConfigJSON), render.SecretsDigest)
	return hex.EncodeToString(h.Sum(nil))
}
