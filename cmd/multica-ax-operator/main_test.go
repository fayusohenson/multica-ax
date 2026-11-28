package main

import (
	"os"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"github.com/fayusohenson/multica-ax/internal/workerpod"
)

const chart = "../../deploy/helm/multica-ax-operator/"

func readChart(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(chart + name)
	require.NoError(t, err)
	return string(b)
}

// The operator chart restates the manager's flag defaults and the credential
// provider's names; they must match Go.
func TestOperatorChartMatchesFlags(t *testing.T) {
	var f flags
	require.NoError(t, newFlagSet(&f).Parse(nil))

	var values struct {
		WatchNamespace         string `json:"watchNamespace"`
		MetricsBindAddress     string `json:"metricsBindAddress"`
		HealthProbeBindAddress string `json:"healthProbeBindAddress"`
		CredentialProvider     struct {
			Namespace    string `json:"namespace"`
			Deployment   string `json:"deployment"`
			ManagePolicy bool   `json:"managePolicy"`
		} `json:"credentialProvider"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(readChart(t, "values.yaml")), &values))
	require.Equal(t, f.watchNamespace, values.WatchNamespace)
	require.Equal(t, f.metricsAddr, values.MetricsBindAddress)
	require.Equal(t, f.probeAddr, values.HealthProbeBindAddress)
	require.Equal(t, f.managePolicy, values.CredentialProvider.ManagePolicy)
	require.Equal(t, workerpod.CredentialProviderNamespace, f.provider.Namespace)
	require.Equal(t, workerpod.CredentialProviderNamespace, values.CredentialProvider.Namespace)
	require.Equal(t, workerpod.CredentialProviderDeployment, f.provider.Name)
	require.Equal(t, workerpod.CredentialProviderDeployment, values.CredentialProvider.Deployment)

	// The generated ClusterRole has a fixed name the hand-written binding names.
	var role struct {
		Metadata struct{ Name string } `json:"metadata"`
		Rules    []struct {
			APIGroups []string `json:"apiGroups"`
			Resources []string `json:"resources"`
			Verbs     []string `json:"verbs"`
		} `json:"rules"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(readChart(t, "templates/role.yaml")), &role))
	require.Contains(t, readChart(t, "templates/rbac.yaml"), "kind: ClusterRole\n  name: "+role.Metadata.Name+"\n")

	// RBAC only lets the operator grant the worker Role verbs it holds.
	var secretVerbs []string
	for _, rule := range role.Rules {
		if slices.Equal(rule.APIGroups, []string{""}) && slices.Contains(rule.Resources, "secrets") {
			secretVerbs = append(secretVerbs, rule.Verbs...)
		}
	}
	require.Subset(t, secretVerbs, workerpod.SecretVerbs)
}
