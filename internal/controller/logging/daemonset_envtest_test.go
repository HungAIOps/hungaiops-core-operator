package logging

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	"github.com/example/rca-operator/internal/common"
	. "github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

type acceptingValidator struct{}

func (acceptingValidator) Validate(context.Context, map[string]string) error { return nil }

type testReporter interface {
	Helper()
	Fatal(...any)
	Error(...any)
	Errorf(string, ...any)
}

func TestLoggingEnvtestSuite(t *testing.T) {
	gomega.RegisterFailHandler(Fail)
	RunSpecs(t, "Logging Controller Envtest Suite")
}

var _ = Describe("DaemonSet reconciliation", func() {
	It("cleans removed targets and reports missing DaemonSets", func() {
		if os.Getenv("KUBEBUILDER_ASSETS") == "" {
			Skip("set KUBEBUILDER_ASSETS to run envtest")
		}
		runEnvtestTargetRemovalAndMissingDaemonSet(GinkgoT())
	})
})

func runEnvtestTargetRemovalAndMissingDaemonSet(t testReporter) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is required")
	}
	root := filepath.Join("..", "..", "..")
	testEnvironment := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join(root, "config", "crd", "bases")}}
	config, err := testEnvironment.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := testEnvironment.Stop(); err != nil {
			t.Errorf("stop envtest: %v", err)
		}
	}()

	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := loggingv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	mgr, err := ctrl.NewManager(config, ctrl.Options{
		Scheme: scheme,
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&appsv1.DaemonSet{}: {Label: labels.Set{common.ManagedLabel: "true"}.AsSelector()},
		}},
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
	})
	if err != nil {
		t.Fatal(err)
	}
	reconciler := &DaemonSetReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Scheme:    mgr.GetScheme(),
		Recorder:  record.NewFakeRecorder(32),
		Validator: acceptingValidator{},
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	managerErr := make(chan error, 1)
	go func() { managerErr <- mgr.Start(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-managerErr:
			if err != nil {
				t.Errorf("manager stopped: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("manager did not stop")
		}
	}()

	apiClient, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	if err := apiClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "vector-system"}}); err != nil {
		t.Fatal(err)
	}
	createDaemonSet := func(name string) {
		ds := &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "vector-system",
				Name:      name,
				Labels:    map[string]string{common.ManagedLabel: "true", "app": name},
			},
			Spec: appsv1.DaemonSetSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "vector", Image: "vector:test"}}},
				},
			},
		}
		if err := apiClient.Create(ctx, ds); err != nil {
			t.Fatal(err)
		}
	}
	createDaemonSet("agent-a")
	createDaemonSet("agent-b")
	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "vector-system", Name: "app"},
		Spec: loggingv1alpha1.VectorPipelineSpec{
			Targets: []loggingv1alpha1.VectorTarget{{Namespace: "vector-system", Name: "agent-a"}},
			Transforms: []loggingv1alpha1.VectorComponent{{
				Name: "parse", Type: "remap",
				Config: runtime.RawExtension{Raw: []byte(`{"source":". = {}"}`)},
			}},
		},
	}
	if err := apiClient.Create(ctx, pipeline); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		configMap := &corev1.ConfigMap{}
		err := apiClient.Get(ctx, types.NamespacedName{Namespace: "vector-system", Name: "agent-a-rca-config"}, configMap)
		_, hasPipeline := configMap.Data["pipeline-vector-system-app.yaml"]
		return err == nil && hasPipeline
	})

	if err := apiClient.Get(ctx, types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}, pipeline); err != nil {
		t.Fatal(err)
	}
	pipeline.Spec.Targets = []loggingv1alpha1.VectorTarget{{Namespace: "vector-system", Name: "agent-b"}}
	if err := apiClient.Update(ctx, pipeline); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		oldConfig := &corev1.ConfigMap{}
		newConfig := &corev1.ConfigMap{}
		oldErr := apiClient.Get(ctx, types.NamespacedName{Namespace: "vector-system", Name: "agent-a-rca-config"}, oldConfig)
		newErr := apiClient.Get(ctx, types.NamespacedName{Namespace: "vector-system", Name: "agent-b-rca-config"}, newConfig)
		_, stale := oldConfig.Data["pipeline-vector-system-app.yaml"]
		_, present := newConfig.Data["pipeline-vector-system-app.yaml"]
		latest := &loggingv1alpha1.VectorPipeline{}
		statusErr := apiClient.Get(ctx, types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}, latest)
		return oldErr == nil && newErr == nil && statusErr == nil && !stale && present &&
			len(latest.Status.Targets) == 1 &&
			latest.Status.Targets[0].Namespace == "vector-system" &&
			latest.Status.Targets[0].Name == "agent-b"
	})

	missing := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "vector-system", Name: "missing-target"},
		Spec: loggingv1alpha1.VectorPipelineSpec{Targets: []loggingv1alpha1.VectorTarget{
			{Namespace: "vector-system", Name: "not-created"},
		}},
	}
	if err := apiClient.Create(ctx, missing); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		latest := &loggingv1alpha1.VectorPipeline{}
		if err := apiClient.Get(ctx, types.NamespacedName{Namespace: missing.Namespace, Name: missing.Name}, latest); err != nil {
			return false
		}
		for _, target := range latest.Status.Targets {
			for _, condition := range target.Conditions {
				if condition.Type == "TargetResolved" && condition.Status == metav1.ConditionFalse && condition.Reason == "NotFound" {
					return true
				}
			}
		}
		return false
	})
}

func waitFor(t testReporter, condition func() bool) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(context.Background(), 100*time.Millisecond, 20*time.Second, true, func(context.Context) (bool, error) {
		return condition(), nil
	}); err != nil {
		t.Fatal(err)
	}
}
