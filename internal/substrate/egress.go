package substrate

import (
	"fmt"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
)

// trustBundleMountPath is the absolute path the egress gateway CA is mounted
// at, per the extraction doc §3.
const trustBundleMountPath = "/run/ate/egress-trust-bundle"

// buildEgressRules maps []EgressRule to []*ateapi.EgressRule using https rules
// only (no cleartext http). A rule with a Header and CredentialURI replaces
// that header on matching requests; a rule with neither is allow-only: the
// host is reachable, nothing is injected (used for MCP allowlist hosts).
func buildEgressRules(rules []EgressRule) ([]*ateapi.EgressRule, error) {
	out := make([]*ateapi.EgressRule, 0, len(rules))
	for i, r := range rules {
		if len(r.Hostnames) == 0 {
			return nil, fmt.Errorf("rule %d has no hostnames", i)
		}
		https := &ateapi.HttpsRule{Hostnames: r.Hostnames}
		if r.Header != "" || r.CredentialURI != "" {
			if r.Header == "" {
				return nil, fmt.Errorf("rule %d has no header", i)
			}
			if r.CredentialURI == "" {
				return nil, fmt.Errorf("rule %d has no credential URI", i)
			}
			https.Effects = &ateapi.HttpRuleEffects{
				ReplaceHeaders: []*ateapi.CredentialHeader{{
					Header:        r.Header,
					Prefix:        r.Prefix,
					CredentialUri: r.CredentialURI,
				}},
			}
		}
		out = append(out, &ateapi.EgressRule{Https: https})
	}
	return out, nil
}
