package egress

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

func httpRule(hostnames ...string) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{Http: &ateapipb.HttpRule{Hostnames: hostnames}}
}

func credEffects() *ateapipb.HttpRuleEffects {
	return &ateapipb.HttpRuleEffects{ReplaceHeaders: []*ateapipb.CredentialHeader{{
		Header:        "Authorization",
		Prefix:        "Bearer ",
		CredentialUri: "ate-secret://k8s.io/default/s/token",
	}}}
}

func httpsRule(effects *ateapipb.HttpRuleEffects, hostnames ...string) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{Https: &ateapipb.HttpsRule{Hostnames: hostnames, Effects: effects}}
}

func passthroughRule(ports *ateapipb.Ports, hostnames ...string) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{TlsPassthrough: &ateapipb.TlsPassthroughRule{Hostnames: hostnames, Ports: ports}}
}

func TestValidateRule(t *testing.T) {
	for _, rule := range []*ateapipb.EgressRule{
		httpsRule(credEffects(), "api.github.com", "api.anthropic.com"),
		httpRule("hooks.internal.example"),
		passthroughRule(&ateapipb.Ports{Numbers: []int32{5432}}, "db.example.com"),
		httpsRule(nil, "*.example.com"),
		passthroughRule(&ateapipb.Ports{All: &ateapipb.AllPorts{}}, "host.example.com"),
	} {
		require.NoError(t, ValidateRule("spec.egress[0]", rule))
	}

	rejections := []struct {
		name    string
		rule    *ateapipb.EgressRule
		wantErr string
	}{
		{
			name:    "bare * hostname",
			rule:    httpRule("*"),
			wantErr: `spec.egress[0].http.hostnames[0]: "*" is not allowed: it matches every host, including hosts inside the cluster`,
		},
		{
			name:    "IPv4 hostname",
			rule:    httpsRule(nil, "1.2.3.4"),
			wantErr: `spec.egress[0].https.hostnames[0]: "1.2.3.4" is not allowed: IP addresses cannot be used, name the host instead`,
		},
		{
			name:    "numeric last label counts as IP",
			rule:    httpRule("example.1"),
			wantErr: "IP addresses cannot be used",
		},
		{
			name:    "localhost",
			rule:    httpRule("localhost"),
			wantErr: `"localhost" is not allowed: it would be the egress gateway's localhost`,
		},
		{
			name:    "subdomain of localhost",
			rule:    httpsRule(nil, "api.localhost"),
			wantErr: `"api.localhost" is not allowed: it would be the egress gateway's localhost`,
		},
		{
			name:    "replace headers on http rule",
			rule:    &ateapipb.EgressRule{Http: &ateapipb.HttpRule{Hostnames: []string{"hooks.internal.example"}, Effects: credEffects()}},
			wantErr: "spec.egress[0].http.effects.replaceHeaders: not allowed on an http rule: the credential would be sent in cleartext",
		},
		{
			name:    "replace headers with wildcard hostname",
			rule:    httpsRule(credEffects(), "*.example.com"),
			wantErr: `spec.egress[0].https.effects.replaceHeaders: not allowed with wildcard hostname "*.example.com": name each host that gets the credential`,
		},
		{
			name:    "tlsPassthrough without ports",
			rule:    passthroughRule(nil, "db.example.com"),
			wantErr: "spec.egress[0].tlsPassthrough.ports: required, set numbers or all",
		},
		{
			name:    "tlsPassthrough with empty ports",
			rule:    passthroughRule(&ateapipb.Ports{}, "db.example.com"),
			wantErr: "spec.egress[0].tlsPassthrough.ports: required, set numbers or all",
		},
		{
			name:    "no rule kind set",
			rule:    &ateapipb.EgressRule{},
			wantErr: "spec.egress[0]: exactly one of http, https, or tlsPassthrough is required",
		},
		{
			name: "two rule kinds set",
			rule: &ateapipb.EgressRule{
				Http:  &ateapipb.HttpRule{Hostnames: []string{"a.example.com"}},
				Https: &ateapipb.HttpsRule{Hostnames: []string{"a.example.com"}},
			},
			wantErr: "spec.egress[0]: exactly one of http, https, or tlsPassthrough is required",
		},
		{
			name:    "wildcard not the whole leftmost label (mid)",
			rule:    httpRule("foo.*.com"),
			wantErr: `spec.egress[0].http.hostnames[0]: "foo.*.com" is not allowed: a wildcard may only be the whole leftmost label`,
		},
		{
			name:    "wildcard not the whole leftmost label (partial label)",
			rule:    httpRule("*foo.example.com"),
			wantErr: `spec.egress[0].http.hostnames[0]: "*foo.example.com" is not allowed: a wildcard may only be the whole leftmost label`,
		},
	}
	for _, tc := range rejections {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRule("spec.egress[0]", tc.rule)
			require.Error(t, err)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestParseSecretURI(t *testing.T) {
	ref := SecretRef{Namespace: "creds", Secret: "multica-endpoint-gw", Key: "api-key"}
	require.Equal(t, "ate-secret://k8s.io/default/creds/multica-endpoint-gw/api-key", ref.URI())
	got, err := ParseSecretURI(ref.URI())
	require.NoError(t, err)
	require.Equal(t, ref, got)
	for _, uri := range []string{"", "ate-secret://k8s.io/default/creds/s", "ate-secret://k8s.io/default/creds/s/k/x", "ate-secret://k8s.io/other/creds/s/k", "ate-secret://k8s.io/default//s/k", "https://creds/hooks/k"} {
		_, err := ParseSecretURI(uri)
		require.ErrorContains(t, err, "is not ate-secret://k8s.io/default/<namespace>/<secret>/<key>", uri)
	}
}

func TestCheckEndpointURL(t *testing.T) {
	u, err := CheckEndpointURL("https://API.example.com/v1")
	require.NoError(t, err)
	require.Equal(t, "/v1", u.Path)
	for raw, want := range map[string]string{
		"http://api.example.com":           "must be an absolute https URL",
		"https:api.example.com":            "must be an absolute https URL",
		"https://u:p@api.example.com":      "must not carry userinfo",
		"https://api.example.com/?a=b":     "must not carry userinfo, a query or a fragment",
		"https://api.example.com/#x":       "must not carry userinfo, a query or a fragment",
		"https://api.example.com:8443":     "must use the default https port",
		"https://10.0.0.1":                 "IP addresses cannot be used",
		"https://localhost":                "egress gateway's localhost",
		"https://api.localhost":            "egress gateway's localhost",
		"https://models":                   "must be public hosts",
		"https://models.svc.cluster.local": "must be public hosts",
	} {
		_, err := CheckEndpointURL(raw)
		require.ErrorContains(t, err, want, raw)
	}
}

func TestHeaderNames(t *testing.T) {
	for _, h := range []string{"x-api-key", "Authorization", "X-Portkey-Api-Key", "x_key"} {
		require.True(t, IsHeaderName(h), h)
		require.False(t, IsReservedHeader(h), h)
	}
	for _, h := range []string{"", "api key", "api-key:", "a\nb"} {
		require.False(t, IsHeaderName(h), h)
	}
	for _, h := range []string{"Host", "cookie", "Proxy-Authorization", "TE"} {
		require.True(t, IsReservedHeader(h), h)
	}
	require.True(t, IsDNSLabel("gw-1"))
	for _, s := range []string{"", "GW", "a/b", strings.Repeat("a", 64)} {
		require.False(t, IsDNSLabel(s), s)
	}
}

func TestAuthPrefix(t *testing.T) {
	for _, tt := range []struct {
		header string
		prefix *string
		git    bool
		want   string
	}{
		{"Authorization", nil, false, "Bearer "},
		{"authorization", nil, true, "Basic "},
		{"X-Api-Key", nil, false, ""},
		{"X-Api-Key", nil, true, ""},
		{"Authorization", new(""), false, ""},
		{"Authorization", new(""), true, ""},
		{"X-Api-Key", new("Key "), false, "Key "},
	} {
		require.Equal(t, tt.want, AuthPrefix(tt.header, tt.prefix, tt.git), "%+v", tt)
	}
}
