// Command multica-ax-operator runs the controller manager that renders one
// multica-ax worker per MulticaAXBridge.
package main

import (
	"cmp"
	"flag"
	"os"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	multicavaxv1alpha1 "github.com/fayusohenson/multica-ax/api/v1alpha1"
	"github.com/fayusohenson/multica-ax/internal/controller"
	"github.com/fayusohenson/multica-ax/internal/kube"
)

func main() {
	os.Exit(run())
}

func run() int {
	var (
		metricsAddr, probeAddr, watchNamespace string
		bridgeImage, defaultTaskImage          string
		enableLeaderElection, managePolicy     bool
		provider                               types.NamespacedName
	)

	fs := flag.NewFlagSet("multica-ax-operator", flag.ContinueOnError)
	fs.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "address the metrics endpoint binds to (0 disables it)")
	fs.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "address the health probes bind to")
	fs.BoolVar(&enableLeaderElection, "leader-elect", false,
		"enable leader election, for multi-replica manager deployments")
	fs.StringVar(&watchNamespace, "watch-namespace", os.Getenv("MULTICA_AX_WATCH_NAMESPACE"),
		"restrict the manager to one namespace (empty watches all; MULTICA_AX_WATCH_NAMESPACE supplies the default)")
	fs.StringVar(&bridgeImage, "bridge-image", os.Getenv("MULTICA_AX_BRIDGE_IMAGE"),
		"default worker (bridge) image, overridden per MulticaAXBridgeClass by spec.bridge.image (MULTICA_AX_BRIDGE_IMAGE supplies the default)")
	fs.StringVar(&defaultTaskImage, "default-task-image", os.Getenv("MULTICA_AX_TASK_IMAGE"),
		"default digest-pinned AX task image, overridden per MulticaAXBridgeClass by spec.tasks.image (MULTICA_AX_TASK_IMAGE supplies the default)")
	fs.StringVar(&provider.Namespace, "credential-provider-namespace", cmp.Or(os.Getenv("CREDENTIAL_PROVIDER_NAMESPACE"), "ate-system"),
		"namespace of the credential provider Deployment and its namespace policy ConfigMap (CREDENTIAL_PROVIDER_NAMESPACE supplies the default)")
	fs.StringVar(&provider.Name, "credential-provider-deployment", cmp.Or(os.Getenv("CREDENTIAL_PROVIDER_DEPLOYMENT"), "k8s-credential-provider"),
		"credential provider Deployment, restarted after a namespace policy grant (CREDENTIAL_PROVIDER_DEPLOYMENT supplies the default)")
	fs.BoolVar(&managePolicy, "manage-namespace-policy", true,
		"grant bridges in the credential provider's namespace policy; false only checks it, for a policy that Helm or GitOps owns")

	opts := zap.Options{}
	opts.BindFlags(fs)
	if err := fs.Parse(os.Args[1:]); err != nil {
		return 2
	}
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		ctrl.Log.Error(err, "cannot build the scheme")
		return 1
	}
	if err := multicavaxv1alpha1.AddToScheme(scheme); err != nil {
		ctrl.Log.Error(err, "cannot register the multica-ax.dev/v1alpha1 types")
		return 1
	}

	managed := cache.ByObject{Label: labels.SelectorFromSet(labels.Set{"app.kubernetes.io/managed-by": "multica-ax-operator"})}
	options := ctrl.Options{
		Scheme: scheme,
		// Watch only the objects the operator labels, not every one in the
		// cluster. Secrets and ConfigMaps are read uncached, so user objects
		// (referenced Secrets, agentIDFrom sources) are visible too; so are
		// Roles and RoleBindings, which may live in a credential namespace
		// outside --watch-namespace. The multica-operator.dev kinds are
		// unstructured, which the client reads uncached by default.
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&corev1.ConfigMap{}:      managed,
			&corev1.ServiceAccount{}: managed,
			&appsv1.Deployment{}:     managed,
		}},
		Client: client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{
			&corev1.Secret{}, &corev1.ConfigMap{}, &rbacv1.Role{}, &rbacv1.RoleBinding{},
		}}},
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "multica-ax-operator.multica-ax.dev",
		// The manager exits once its context ends, so a successor need not
		// wait out the lease.
		LeaderElectionReleaseOnCancel: true,
	}
	if watchNamespace != "" {
		options.Cache.DefaultNamespaces = map[string]cache.Config{watchNamespace: {}}
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), options)
	if err != nil {
		ctrl.Log.Error(err, "cannot start the manager")
		return 1
	}

	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		ctrl.Log.Error(err, "cannot build the Kubernetes clientset")
		return 1
	}
	reconciler := &controller.MulticaAXBridgeReconciler{
		Client:             mgr.GetClient(),
		Scheme:             mgr.GetScheme(),
		BridgeImage:        bridgeImage,
		DefaultTaskImage:   defaultTaskImage,
		NewRuntimeAPI:      controller.NewRuntimeAPI,
		NamespacePolicy:    kube.NewK8sNamespacePolicy(clientset, provider.Namespace),
		ProviderRestarter:  kube.NewK8sDeploymentRestarter(clientset),
		CredentialProvider: provider,
		PolicyReadOnly:     !managePolicy,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "cannot register the MulticaAXBridge controller")
		return 1
	}
	statusControllers := map[string]interface{ SetupWithManager(ctrl.Manager) error }{
		"MulticaAXBridgeClass": &controller.MulticaAXBridgeClassReconciler{
			Client: mgr.GetClient(), BridgeImage: bridgeImage, DefaultTaskImage: defaultTaskImage,
		},
		"MulticaAXProfile":          &controller.MulticaAXProfileReconciler{Client: mgr.GetClient()},
		"MulticaAXAgentCredentials": &controller.MulticaAXAgentCredentialsReconciler{Client: mgr.GetClient()},
	}
	for kind, c := range statusControllers {
		if err := c.SetupWithManager(mgr); err != nil {
			ctrl.Log.Error(err, "cannot register the "+kind+" controller")
			return 1
		}
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "cannot register the health check")
		return 1
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "cannot register the ready check")
		return 1
	}

	ctrl.Log.Info("starting the multica-ax operator")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		ctrl.Log.Error(err, "the manager stopped with an error")
		return 1
	}
	return 0
}
