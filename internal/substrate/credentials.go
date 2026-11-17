package substrate

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/fayusohenson/multica-substrate/internal/config"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// ErrSecretKeyMissing is the sentinel returned when a Secret exists but does
// not carry the requested key. Callers that treat an absent Secret as
// provisionable (setup) treat this the same way while never overwriting the
// Secret or its other keys.
var ErrSecretKeyMissing = errors.New("substrate: secret key missing")

// Credentials manages the K8s Secrets a set of EgressRules references.
type Credentials interface {
	EnsureSecret(ctx context.Context, ns, name, key, value string) error
	// EnsureSecretIfKeyAbsent sets key=value without ever overwriting an
	// existing key value: setup's placeholder path must not clobber a real
	// credential written concurrently after the caller's read. It creates the
	// Secret when absent; when the Secret exists (including a create race it
	// loses), it re-reads and writes the key only when still absent. It
	// reports the key's current value when it was already present (left
	// untouched).
	EnsureSecretIfKeyAbsent(ctx context.Context, ns, name, key, value string) (existing string, present bool, err error)
	GetSecret(ctx context.Context, ns, name, key string) (string, error)
	DeleteSecret(ctx context.Context, ns, name string) error
}

type secretCredentials struct {
	clientset kubernetes.Interface
}

// NewK8sCredentials constructs a Credentials backed by a Kubernetes clientset
// (any kubernetes.Interface, including the fake clientset used in tests).
func NewK8sCredentials(clientset kubernetes.Interface) Credentials {
	return &secretCredentials{clientset: clientset}
}

// ensureAttempts bounds the Conflict/AlreadyExists retry loop of the
// ensure-style writes (Secrets, egress policies, the namespace policy): a
// persistently contended resource yields a hard error instead of spinning.
const ensureAttempts = 5

// conflictRetryDelay is the pause between lost-race retry attempts, so a
// contended write does not hammer the API server in a tight loop.
const conflictRetryDelay = 100 * time.Millisecond

// sleepCtx sleeps d, returning early with ctx.Err() when ctx is canceled.
func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// EnsureSecret creates or updates the Secret, setting key to value. The Secret
// is created with exactly the given name (the caller owns DNS-1123 validation).
// A concurrent writer (Conflict from Update, AlreadyExists from Create) is
// retried against the fresh state: this path also blanks task tokens, so a
// lost race must never silently leave the previous token in place.
func (c *secretCredentials) EnsureSecret(ctx context.Context, ns, name, key, value string) error {
	for range ensureAttempts {
		done, err := c.ensureSecretOnce(ctx, ns, name, key, value)
		if err != nil || done {
			return err
		}
		if err := sleepCtx(ctx, conflictRetryDelay); err != nil {
			return fmt.Errorf("substrate: update secret %s/%s: %w", ns, name, err)
		}
	}
	return fmt.Errorf("substrate: update secret %s/%s: conflict persists after %d attempts", ns, name, ensureAttempts)
}

// EnsureSecretIfKeyAbsent implements Credentials. Like EnsureSecret it retries
// a lost race against the fresh state, bounded, sleeping between attempts.
func (c *secretCredentials) EnsureSecretIfKeyAbsent(ctx context.Context, ns, name, key, value string) (string, bool, error) {
	for range ensureAttempts {
		existing, present, done, err := c.ensureSecretIfKeyAbsentOnce(ctx, ns, name, key, value)
		if err != nil || done {
			return existing, present, err
		}
		if err := sleepCtx(ctx, conflictRetryDelay); err != nil {
			return "", false, fmt.Errorf("substrate: ensure secret %s/%s: %w", ns, name, err)
		}
	}
	return "", false, fmt.Errorf("substrate: ensure secret %s/%s: conflict persists after %d attempts", ns, name, ensureAttempts)
}

// ensureSecretIfKeyAbsentOnce performs one get/create-or-key-absent round. It
// returns done=false when the write must be retried (a lost race against a
// concurrent writer), and wraps every other error.
func (c *secretCredentials) ensureSecretIfKeyAbsentOnce(ctx context.Context, ns, name, key, value string) (string, bool, bool, error) {
	existing, err := c.clientset.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Data:       map[string][]byte{key: []byte(value)},
		}
		if _, err := c.clientset.CoreV1().Secrets(ns).Create(ctx, secret, metav1.CreateOptions{}); err != nil {
			if k8serrors.IsAlreadyExists(err) {
				// Lost a create race: re-read the winner and fall through
				// to the key-absent check below.
				return "", false, false, nil
			}
			return "", false, false, fmt.Errorf("substrate: create secret %s/%s: %w", ns, name, err)
		}
		return "", false, true, nil
	case err != nil:
		return "", false, false, fmt.Errorf("substrate: get secret %s/%s: %w", ns, name, err)
	}

	if v, ok := existing.Data[key]; ok {
		// The key already holds a value (possibly written concurrently after
		// the caller's read): leave it untouched.
		return string(v), true, true, nil
	}
	if existing.Data == nil {
		existing.Data = map[string][]byte{}
	}
	existing.Data[key] = []byte(value)
	if _, err := c.clientset.CoreV1().Secrets(ns).Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
		if k8serrors.IsConflict(err) {
			// A concurrent writer changed the Secret between our Get and
			// Update: re-read and re-check the key.
			return "", false, false, nil
		}
		return "", false, false, fmt.Errorf("substrate: update secret %s/%s: %w", ns, name, err)
	}
	return "", false, true, nil
}

// ensureSecretOnce performs one get/create-or-update round. It returns
// done=false when the write must be retried (a lost race against a concurrent
// writer), and wraps every other error.
func (c *secretCredentials) ensureSecretOnce(ctx context.Context, ns, name, key, value string) (bool, error) {
	existing, err := c.clientset.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
	switch {
	case k8serrors.IsNotFound(err):
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Data:       map[string][]byte{key: []byte(value)},
		}
		if _, err := c.clientset.CoreV1().Secrets(ns).Create(ctx, secret, metav1.CreateOptions{}); err != nil {
			if k8serrors.IsAlreadyExists(err) {
				// Lost a create race: re-read the winner and fall through
				// to the merge/update path.
				return false, nil
			}
			return false, fmt.Errorf("substrate: create secret %s/%s: %w", ns, name, err)
		}
		return true, nil
	case err != nil:
		return false, fmt.Errorf("substrate: get secret %s/%s: %w", ns, name, err)
	}

	if existing.Data == nil {
		existing.Data = map[string][]byte{}
	}
	existing.Data[key] = []byte(value)
	if _, err := c.clientset.CoreV1().Secrets(ns).Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
		if k8serrors.IsConflict(err) {
			// A concurrent writer changed the Secret between our Get and
			// Update: re-merge against the fresh state.
			return false, nil
		}
		return false, fmt.Errorf("substrate: update secret %s/%s: %w", ns, name, err)
	}
	return true, nil
}

// GetSecret fetches key from the named Secret.
func (c *secretCredentials) GetSecret(ctx context.Context, ns, name, key string) (string, error) {
	secret, err := c.clientset.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return "", ErrNotFound
		}
		return "", fmt.Errorf("substrate: get secret %s/%s: %w", ns, name, err)
	}
	if b, ok := secret.Data[key]; ok {
		return string(b), nil
	}
	return "", fmt.Errorf("substrate: secret %s/%s missing key %q: %w", ns, name, key, ErrSecretKeyMissing)
}

// DeleteSecret deletes the named Secret. A missing Secret is not an error.
func (c *secretCredentials) DeleteSecret(ctx context.Context, ns, name string) error {
	err := c.clientset.CoreV1().Secrets(ns).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("substrate: delete secret %s/%s: %w", ns, name, err)
	}
	return nil
}

// providerFamily normalizes a Profile.ModelProvider to its auth-header
// family: "anthropic" for "anthropic"/"anthropic-…", "google" for
// "google"/"gemini"/"google-…"/"gemini-…", and "" for anything else (literal
// hosts, other providers, unknown values).
func providerFamily(p config.Profile) string {
	return p.ModelFamily()
}

// modelProviderHost maps a Profile.ModelProvider to its API hostname. A value
// that contains a dot is treated as a literal hostname. Known provider families
// accept both the bare name and a "<family>-..." variant (for example
// "anthropic-beta" or "google-vertex"). An unknown value with no dot yields ""
// (no model rule; documented behavior).
func modelProviderHost(p config.Profile) string {
	return p.ModelHost()
}

// ModelAuthHeader returns the egress credential header and value prefix for a
// profile's model provider. Anthropic and Google authenticate with a dedicated
// header and no prefix; every other provider uses "Authorization" + "Bearer ".
// Explicit Profile.ModelAuthHeader/ModelAuthPrefix values win, so operators can
// describe compatible endpoints without a code change.
func ModelAuthHeader(p config.Profile) (header, prefix string) {
	switch providerFamily(p) {
	case "anthropic":
		header, prefix = "x-api-key", ""
	case "google":
		header, prefix = "x-goog-api-key", ""
	default:
		header, prefix = "Authorization", "Bearer "
	}
	if h := strings.TrimSpace(p.ModelAuthHeader); h != "" {
		header = h
	}
	if p.ModelAuthPrefix != "" {
		prefix = p.ModelAuthPrefix
	}
	return header, prefix
}

// AgentCred is one agent-scoped credential rule: the header to replace on
// requests to the host and the Secret the value comes from.
type AgentCred struct {
	Header string
	Prefix string
	Ref    CredentialRef
}

// DefaultEgressRules builds the egress rule set for a profile: one https rule
// per git host (prefix "Basic " when a credential is usable, pass-through
// otherwise), one for the model provider endpoint (header and prefix from
// ModelAuthHeader), one for the Multica server host (prefix "Bearer "), one
// per agent-scoped credential host, and one per operator/allowlisted MCP
// host. The Multica server hostname is passed explicitly (it lives on the
// Config, not the Profile). All credential URIs are
// ate-secret://k8s.io/default/<namespace>/<secret>/<key>. No cleartext http
// rules are emitted.
//
// MCP rule precedence per host (see the MCP comment below): a host covered by
// p.MCPAuth emits the credential-replacement rule keyed by mcpCreds[host];
// every other MCP host is allow-only. mcp_share_model_host skips MCP hosts
// equal to the model provider's host (the model rule covers them).
//
// It returns the rules plus a slice of human-readable warnings describing
// configured inputs that produced no rule (an unrecognized model provider
// with no dot, an empty agent credential host, or an unusable operator
// mcp_servers URL). A git host without a usable credential is not a warning:
// the pass-through rule is the intended anonymous-clone configuration.
func DefaultEgressRules(p config.Profile, multicaServerHost string, gitCreds map[string]CredentialRef, modelCred, multicaCred CredentialRef, agentCreds map[string]AgentCred, mcpHosts []string, mcpCreds map[string]CredentialRef) (rules []EgressRule, warnings []string) {
	for _, host := range p.GitHosts {
		ref, ok := gitCreds[host]
		if ok && ref != (CredentialRef{}) {
			rules = append(rules, EgressRule{
				Hostnames:     []string{host},
				Header:        "Authorization",
				Prefix:        "Basic ",
				CredentialURI: credentialURI(ref),
			})
			continue
		}
		// No usable credential: the host stays reachable without header
		// injection, so public repositories clone anonymously. (A deny would
		// also deny those clones: the policy is deny-by-default.)
		rules = append(rules, EgressRule{Hostnames: []string{host}})
	}

	if mh := modelProviderHost(p); mh != "" {
		header, prefix := ModelAuthHeader(p)
		rules = append(rules, EgressRule{
			Hostnames:     []string{mh},
			Header:        header,
			Prefix:        prefix,
			CredentialURI: credentialURI(modelCred),
		})
	} else if p.ModelProvider != "" {
		warnings = append(warnings, fmt.Sprintf("unrecognized model provider %q (no dot, no mapping); skipping egress rule", p.ModelProvider))
	}

	if multicaServerHost != "" {
		rules = append(rules, EgressRule{
			Hostnames:     []string{multicaServerHost},
			Header:        "Authorization",
			Prefix:        "Bearer ",
			CredentialURI: credentialURI(multicaCred),
		})
	}

	for _, host := range slices.Sorted(maps.Keys(agentCreds)) {
		cred := agentCreds[host]
		if cred.Ref == (CredentialRef{}) {
			warnings = append(warnings, fmt.Sprintf("agent credential for host %q has no Secret; skipping egress rule", host))
			continue
		}
		if cred.Header == "" {
			cred.Header = "Authorization"
			if cred.Prefix == "" {
				cred.Prefix = "Bearer "
			}
		}
		rules = append(rules, EgressRule{
			Hostnames:     []string{host},
			Header:        cred.Header,
			Prefix:        cred.Prefix,
			CredentialURI: credentialURI(cred.Ref),
		})
	}

	// MCP rules. One rule per host: the gateway rejects two rules sharing a
	// hostname, and the same host may legitimately carry several servers
	// (one gateway) or appear in both the operator declarations and the
	// agent allowlist. Rule precedence per host:
	//   1. A credentialed source (mcp_auth) → the rule carries the header
	//      replacement.
	//   2. Otherwise allow-only (operator servers, mcp_hosts) → reachable,
	//      no injection.
	// A host covered by the model provider's rule (mcp_share_model_host) is
	// skipped entirely: that rule already makes the host reachable, and
	// OpenCode's provider config supplies the Authorization header itself.
	// MCPAuth keys are lowercase hostnames (normalized at load), and mcpCreds
	// carries the matching credential refs under the same keys.
	mcpSeen := map[string]bool{}
	emitMCP := func(host string) {
		host = strings.ToLower(strings.TrimSpace(host))
		if host == "" || mcpSeen[host] {
			return
		}
		mcpSeen[host] = true
		if p.MCPShareModelHost && host == modelProviderHost(p) {
			return // covered by the model provider's rule
		}
		if cred, ok := p.MCPAuth[host]; ok {
			header, prefix := mcpAuthHeader(cred)
			rules = append(rules, EgressRule{
				Hostnames:     []string{host},
				Header:        header,
				Prefix:        prefix,
				CredentialURI: credentialURI(mcpCreds[host]),
			})
			return
		}
		rules = append(rules, EgressRule{Hostnames: []string{host}})
	}
	for name, server := range p.MCPServers {
		u, err := url.Parse(strings.TrimSpace(server.URL))
		if err != nil || u.Hostname() == "" {
			// Config validation rejects this at load; skip defensively.
			warnings = append(warnings, fmt.Sprintf("operator mcp server %q has an unusable url %q; no egress rule emitted", name, server.URL))
			continue
		}
		emitMCP(u.Hostname())
	}
	for _, host := range mcpHosts {
		emitMCP(host)
	}

	return rules, warnings
}

// mcpAuthHeader returns the credential-replacement header and value prefix
// for one MCPCredential. An empty Header defaults to "Authorization" with
// the "Bearer " prefix; a set Header without Prefix sends the credential
// value unprefixed.
func mcpAuthHeader(cred config.MCPCredential) (header, prefix string) {
	return MCPAuthHeader(cred)
}

// credentialURI renders the k8s.io provider credential URI. The path begins
// with the "default" local locator segment, per the reference provider grammar
// (cmd/credential-provider/kubernetes-secrets/kubeprovider.go): only local
// Secrets are served.
func credentialURI(ref CredentialRef) string {
	return fmt.Sprintf("ate-secret://k8s.io/default/%s/%s/%s", ref.Namespace, ref.Secret, ref.Key)
}
