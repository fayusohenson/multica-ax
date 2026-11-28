package workerpod

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"
)

const chart = "../../deploy/helm/multica-ax/"

func readChart(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(chart + name)
	require.NoError(t, err)
	return string(b)
}

// The bridge chart restates the pod contract in YAML; it must match Go.
func TestBridgeChartMatchesWorkerPod(t *testing.T) {
	var values struct {
		TerminationGracePeriodSeconds int64 `json:"terminationGracePeriodSeconds"`
		PodSecurityContext            struct {
			RunAsUser  int64 `json:"runAsUser"`
			RunAsGroup int64 `json:"runAsGroup"`
			FSGroup    int64 `json:"fsGroup"`
		} `json:"podSecurityContext"`
		Service struct {
			Port int `json:"port"`
		} `json:"service"`
		Resources struct {
			Requests struct{ CPU, Memory string } `json:"requests"`
			Limits   struct{ CPU, Memory string } `json:"limits"`
		} `json:"resources"`
		Credentials struct {
			ProviderNamespace  string `json:"providerNamespace"`
			ProviderDeployment string `json:"providerDeployment"`
		} `json:"credentials"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(readChart(t, "values.yaml")), &values))
	require.Equal(t, int64(TerminationGracePeriod.Seconds()), values.TerminationGracePeriodSeconds)
	for _, id := range []int64{values.PodSecurityContext.RunAsUser, values.PodSecurityContext.RunAsGroup, values.PodSecurityContext.FSGroup} {
		require.Equal(t, int64(UID), id)
	}
	require.Equal(t, HealthPort, values.Service.Port)
	require.Equal(t, [4]string{CPURequest, MemoryRequest, CPULimit, MemoryLimit},
		[4]string{values.Resources.Requests.CPU, values.Resources.Requests.Memory, values.Resources.Limits.CPU, values.Resources.Limits.Memory})
	require.Equal(t, CredentialProviderNamespace, values.Credentials.ProviderNamespace)
	require.Equal(t, CredentialProviderDeployment, values.Credentials.ProviderDeployment)

	deployment := readChart(t, "templates/deployment.yaml")
	for _, want := range []string{
		"containerPort: " + strconv.Itoa(HealthPort),
		"path: " + ReadyPath,
		"path: " + LivePath,
		"value: " + RouterTLSMountPath + "/" + RouterCAFile,
		"value: " + RouterTLSMountPath + "/" + RouterCertBundle,
		"mountPath: " + RouterTLSMountPath,
		"signerName: " + RouterCASigner,
		"signerName: " + RouterCertSigner,
		RouterCALabel + ": " + RouterCALabelValue,
		"path: " + RouterCAFile,
		"credentialBundlePath: " + RouterCertBundle,
		"keyType: " + RouterCertKeyType,
		"mountPath: " + JournalVolumeDir + "\n",
		`args: ["--config", "` + ConfigDir + "/" + ConfigFile + `"]`,
		"mountPath: " + ConfigDir + "\n",
		"terminationMessagePolicy: FallbackToLogsOnError",
	} {
		require.Contains(t, deployment, want)
	}
	for _, p := range []Probe{StartupProbe, ReadinessProbe, LivenessProbe} {
		require.Contains(t, deployment, fmt.Sprintf("path: %s\n              port: http\n            periodSeconds: %d\n            failureThreshold: %d\n",
			p.Path, p.PeriodSeconds, p.FailureThreshold))
	}
	// The startup probe gates liveness, as in the operator-rendered worker.
	require.NotContains(t, deployment, "initialDelaySeconds")
	require.NotContains(t, deployment, "initContainers", "fsGroup alone lets the bridge create its journal directory")

	rbac := readChart(t, "templates/rbac.yaml")
	require.Contains(t, rbac, `resourceNames: ["`+NamespacePolicyConfigMap+`"]`)
	require.Contains(t, rbac, "resources: [\"secrets\"]\n    verbs: [\""+strings.Join(SecretVerbs, `", "`)+"\"]\n")
}
