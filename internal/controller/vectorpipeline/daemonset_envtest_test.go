package vectorpipeline

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	. "github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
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

var _ = Describe("VectorTargetConfig reconciliation", func() {
	It("creates configs without a DaemonSet, re-enqueues removed refs, and reports missing targets", func() {
		if os.Getenv("KUBEBUILDER_ASSETS") == "" {
			Skip("set KUBEBUILDER_ASSETS to run envtest")
		}
		runEnvtestTargetConfigFlow(GinkgoT())
	})
})

func runEnvtestTargetConfigFlow(t testReporter) {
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
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
	})
	if err != nil {
		t.Fatal(err)
	}
	reconciler := &VectorTargetConfigReconciler{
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
	for _, namespace := range []string{"vector-system", "observability"} {
		if err := apiClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
			t.Fatal(err)
		}
	}

	createTargetConfig := func(name, targetName, configMapName string) *loggingv1alpha1.VectorTargetConfig {
		targetConfig := &loggingv1alpha1.VectorTargetConfig{
			ObjectMeta: metav1.ObjectMeta{Namespace: "observability", Name: name},
			Spec: loggingv1alpha1.VectorTargetConfigSpec{
				Target:    loggingv1alpha1.VectorTarget{Namespace: "vector-system", Name: targetName},
				ConfigMap: loggingv1alpha1.VectorTargetConfigMap{Name: configMapName},
			},
		}
		if err := apiClient.Create(ctx, targetConfig); err != nil {
			t.Fatal(err)
		}
		return targetConfig
	}
	createTargetConfig("agent-a", "agent-a", "agent-a-config")
	createTargetConfig("agent-b", "agent-b", "agent-b-config")
	createTargetConfig("not-created", "not-created", "not-created-config")

	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "observability", Name: "app"},
		Spec: loggingv1alpha1.VectorPipelineSpec{
			TargetConfigRef: loggingv1alpha1.VectorTargetConfigReference{Name: "agent-a"},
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
		err := apiClient.Get(ctx, types.NamespacedName{Namespace: "vector-system", Name: "agent-a-config"}, configMap)
		_, hasPipeline := configMap.Data["rca-pipeline-observability-app.yaml"]
		targetConfig := &loggingv1alpha1.VectorTargetConfig{}
		statusErr := apiClient.Get(ctx, types.NamespacedName{Namespace: "observability", Name: "agent-a"}, targetConfig)
		return err == nil && hasPipeline && statusErr == nil &&
			findCondition(targetConfig.Status.Conditions, "TargetResolved") != nil &&
			findCondition(targetConfig.Status.Conditions, "TargetResolved").Reason == "DaemonSetNotFound"
	})

	createDaemonSet := func(name string) {
		ds := &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{Namespace: "vector-system", Name: name, Labels: map[string]string{"app": name}},
			Spec: appsv1.DaemonSetSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{
							Name: "vector", Image: "vector:test",
							Args:         []string{"--config-dir", "/etc/vector", "--watch-config"},
							VolumeMounts: []corev1.VolumeMount{{Name: "config", MountPath: "/etc/vector"}},
						}},
						Volumes: []corev1.Volume{{Name: "config", VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: name + "-config"}},
						}}},
					},
				},
			},
		}
		if err := apiClient.Create(ctx, ds); err != nil {
			t.Fatal(err)
		}
	}
	createDaemonSet("agent-a")
	createDaemonSet("agent-b")

	waitFor(t, func() bool {
		targetConfig := &loggingv1alpha1.VectorTargetConfig{}
		err := apiClient.Get(ctx, types.NamespacedName{Namespace: "observability", Name: "agent-a"}, targetConfig)
		condition := findCondition(targetConfig.Status.Conditions, "TargetResolved")
		return err == nil && condition != nil && condition.Status == metav1.ConditionTrue
	})

	if err := apiClient.Get(ctx, types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}, pipeline); err != nil {
		t.Fatal(err)
	}
	pipeline.Spec.TargetConfigRef.Name = "agent-b"
	if err := apiClient.Update(ctx, pipeline); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		oldConfig := &corev1.ConfigMap{}
		newConfig := &corev1.ConfigMap{}
		oldErr := apiClient.Get(ctx, types.NamespacedName{Namespace: "vector-system", Name: "agent-a-config"}, oldConfig)
		newErr := apiClient.Get(ctx, types.NamespacedName{Namespace: "vector-system", Name: "agent-b-config"}, newConfig)
		_, stale := oldConfig.Data["rca-pipeline-observability-app.yaml"]
		_, present := newConfig.Data["rca-pipeline-observability-app.yaml"]
		return oldErr == nil && newErr == nil && !stale && present
	})

	missing := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "observability", Name: "missing-target"},
		Spec: loggingv1alpha1.VectorPipelineSpec{
			TargetConfigRef: loggingv1alpha1.VectorTargetConfigReference{Name: "not-created"},
		},
	}
	if err := apiClient.Create(ctx, missing); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		configMap := &corev1.ConfigMap{}
		configMapErr := apiClient.Get(ctx, types.NamespacedName{Namespace: "vector-system", Name: "not-created-config"}, configMap)
		targetConfig := &loggingv1alpha1.VectorTargetConfig{}
		statusErr := apiClient.Get(ctx, types.NamespacedName{Namespace: "observability", Name: "not-created"}, targetConfig)
		condition := findCondition(targetConfig.Status.Conditions, "TargetResolved")
		return configMapErr == nil && statusErr == nil && condition != nil &&
			condition.Status == metav1.ConditionFalse && condition.Reason == "DaemonSetNotFound"
	})
}

func waitFor(t testReporter, condition func() bool) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(context.Background(), 100*time.Millisecond, 30*time.Second, true, func(context.Context) (bool, error) {
		return condition(), nil
	}); err != nil {
		t.Fatal(err)
	}
}
