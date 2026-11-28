// Package egress holds the facts of AX gateway egress rules: validation as the
// pinned ax-server applies it, hostnames and k8s.io credential URIs.
package egress

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strings"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"golang.org/x/net/publicsuffix"
	"google.golang.org/protobuf/encoding/protojson"
)

// NormalizeHost lowercases and trims; hosts match case-insensitively on the
// wire.
func NormalizeHost(h string) string {
	return strings.ToLower(strings.TrimSpace(h))
}

var (
	dnsLabel        = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	headerToken     = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
	reservedHeaders = []string{"host", "content-length", "transfer-encoding", "connection", "cookie", "proxy-authorization", "te", "upgrade", "keep-alive", "trailer"}
)

// IsDNSLabel reports whether s may name a model endpoint.
func IsDNSLabel(s string) bool { return dnsLabel.MatchString(s) }

// IsHeaderName reports whether s is an RFC 9110 header field name.
func IsHeaderName(s string) bool { return headerToken.MatchString(s) }

// IsReservedHeader reports whether the gateway must never replace header.
func IsReservedHeader(header string) bool {
	return slices.Contains(reservedHeaders, strings.ToLower(header))
}

// SecretRef identifies a key of a Kubernetes Secret.
type SecretRef struct {
	Namespace string
	Secret    string
	Key       string
}

// Credential is a header the gateway injects from a Secret, replacing the
// value prefix + placeholder the sandbox sends.
type Credential struct {
	Header string
	Prefix string
	Secret SecretRef
}

// AuthPrefix is the value prefix for a credential on header: prefix when set,
// where "" sends the raw value; otherwise "Bearer " on Authorization ("Basic "
// for git, whose Secret holds base64("<user>:<pat>")) and none on any other
// header.
func AuthPrefix(header string, prefix *string, git bool) string {
	switch {
	case prefix != nil:
		return *prefix
	case !strings.EqualFold(header, "Authorization"):
		return ""
	case git:
		return "Basic "
	}
	return "Bearer "
}

// CredentialURIPrefix starts every k8s.io credential-provider URI; "default"
// is the provider's local-locator segment, not a namespace.
const CredentialURIPrefix = "ate-secret://k8s.io/default/"

// URI renders the k8s.io credential-provider URI.
func (r SecretRef) URI() string {
	return CredentialURIPrefix + r.Namespace + "/" + r.Secret + "/" + r.Key
}

// ParseSecretURI is the inverse of SecretRef.URI.
func ParseSecretURI(uri string) (SecretRef, error) {
	rest, ok := strings.CutPrefix(uri, CredentialURIPrefix)
	parts := strings.Split(rest, "/")
	if !ok || len(parts) != 3 || slices.Contains(parts, "") {
		return SecretRef{}, fmt.Errorf("credential URI %q is not %s<namespace>/<secret>/<key>", uri, CredentialURIPrefix)
	}
	return SecretRef{Namespace: parts[0], Secret: parts[1], Key: parts[2]}, nil
}

// ParseRule decodes one ateapi.v1.EgressRule strictly.
func ParseRule(raw json.RawMessage) (*ateapipb.EgressRule, error) {
	rule := &ateapipb.EgressRule{}
	if err := protojson.Unmarshal(raw, rule); err != nil {
		return nil, err
	}
	return rule, nil
}

// RuleCredentialURIs returns the credential URIs a rule injects.
func RuleCredentialURIs(rule *ateapipb.EgressRule) []string {
	_, _, effects, _ := ruleFields(rule)
	var uris []string
	for _, h := range effects.GetReplaceHeaders() {
		uris = append(uris, h.GetCredentialUri())
	}
	return uris
}

// RuleHostnames returns the hostnames a rule selects, or nil when the rule
// does not set exactly one kind.
func RuleHostnames(rule *ateapipb.EgressRule) []string {
	_, hostnames, _, _ := ruleFields(rule)
	return hostnames
}

// ValidateRule implements the pinned ax-server's per-rule validation
// (internal/apivalidation.ValidateGateway) plus Substrate's hostname wildcard
// rule.
func ValidateRule(field string, rule *ateapipb.EgressRule) error {
	kind, hostnames, effects, ports := ruleFields(rule)
	if kind == "" {
		return fmt.Errorf("%s: exactly one of http, https, or tlsPassthrough is required", field)
	}
	field += "." + kind
	credential := len(effects.GetReplaceHeaders()) > 0
	if credential && kind == "http" {
		return fmt.Errorf("%s.effects.replaceHeaders: not allowed on an http rule: the credential would be sent in cleartext", field)
	}
	for j, name := range hostnames {
		if reason := deniedHostname(name); reason != "" {
			return fmt.Errorf("%s.hostnames[%d]: %q is not allowed: %s", field, j, name, reason)
		}
		if err := checkHostnameWildcard(name); err != nil {
			return fmt.Errorf("%s.hostnames[%d]: %q is not allowed: %w", field, j, name, err)
		}
		if credential && strings.HasPrefix(name, "*.") {
			return fmt.Errorf("%s.effects.replaceHeaders: not allowed with wildcard hostname %q: name each host that gets the credential", field, name)
		}
	}
	// Unlike http and https, passthrough has no default port.
	if kind == "tlsPassthrough" && ports.GetAll() == nil && len(ports.GetNumbers()) == 0 {
		return fmt.Errorf("%s.ports: required, set numbers or all", field)
	}
	return nil
}

// DeniedHost returns why host cannot be a derived rule's hostname. The gateway
// allows a wildcard only on pass-through rules.
func DeniedHost(host string, credentialed bool) string {
	if reason := deniedHostname(host); reason != "" {
		return reason
	}
	if err := checkHostnameWildcard(host); err != nil {
		return err.Error()
	}
	if credentialed && strings.HasPrefix(host, "*.") {
		return "a credential cannot be injected on a wildcard host; name each host that gets it"
	}
	return ""
}

// CheckEndpointURL requires a public host on the default https port, since
// the host becomes a credential rule.
func CheckEndpointURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("not a valid URL")
	}
	if u.Scheme != "https" || u.Host == "" {
		return nil, errors.New("must be an absolute https URL")
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(raw, "#") {
		return nil, errors.New("must not carry userinfo, a query or a fragment")
	}
	if p := u.Port(); p != "" && p != "443" {
		return nil, errors.New("must use the default https port")
	}
	host := NormalizeHost(u.Hostname())
	if reason := DeniedHost(host, true); reason != "" {
		return nil, fmt.Errorf("host %q is not allowed: %s", host, reason)
	}
	if !publicHostname(host) {
		return nil, fmt.Errorf("host %q is not allowed: model endpoints must be public hosts under an ICANN top-level domain", host)
	}
	return u, nil
}

// publicHostname requires an ICANN TLD and a label beyond the public suffix,
// ruling out search-domain single labels and .svc/.internal/.local names.
func publicHostname(host string) bool {
	if host == "" || strings.HasSuffix(host, ".") || strings.HasPrefix(host, ".") {
		return false
	}
	tld := host[strings.LastIndexByte(host, '.')+1:]
	if suffix, icann := publicsuffix.PublicSuffix(tld); !icann || suffix != tld {
		return false
	}
	_, err := publicsuffix.EffectiveTLDPlusOne(host)
	return err == nil
}

// ruleFields is kept verbatim with the pinned module's apivalidation.
func ruleFields(rule *ateapipb.EgressRule) (kind string, hostnames []string, effects *ateapipb.HttpRuleEffects, ports *ateapipb.Ports) {
	http, https, passthrough := rule.GetHttp(), rule.GetHttps(), rule.GetTlsPassthrough()
	switch {
	case http != nil && https == nil && passthrough == nil:
		return "http", http.GetHostnames(), http.GetEffects(), http.GetPorts()
	case https != nil && http == nil && passthrough == nil:
		return "https", https.GetHostnames(), https.GetEffects(), https.GetPorts()
	case passthrough != nil && http == nil && https == nil:
		return "tlsPassthrough", passthrough.GetHostnames(), nil, passthrough.GetPorts()
	}
	return "", nil, nil, nil
}

// deniedHostname is kept verbatim with the pinned module's apivalidation.
func deniedHostname(name string) string {
	switch {
	case name == "*":
		return "it matches every host, including hosts inside the cluster"
	case isIPAddress(name):
		return "IP addresses cannot be used, name the host instead"
	case name == "localhost" || strings.HasSuffix(name, ".localhost"):
		return "it would be the egress gateway's localhost; a task reaches its own without a rule"
	}
	return ""
}

func checkHostnameWildcard(name string) error {
	for i, label := range strings.Split(name, ".") {
		if !strings.Contains(label, "*") {
			continue
		}
		if i == 0 && label == "*" {
			return nil
		}
		return errors.New("a wildcard may only be the whole leftmost label, as in *.example.com")
	}
	return nil
}

// isIPAddress reports whether name is an IP address; as in Agent Substrate, a
// name whose last label is numeric counts as one.
func isIPAddress(name string) bool {
	if _, err := netip.ParseAddr(name); err == nil {
		return true
	}
	last := name[strings.LastIndexByte(name, '.')+1:]
	return last != "" && strings.Trim(last, "0123456789") == ""
}
