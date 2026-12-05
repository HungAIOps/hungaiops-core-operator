package vectorpipeline

import (
	"context"
	"testing"
	"time"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestNewerDuplicateTargetConfigIsRejected(t *testing.T) {
	old := loggingv1alpha1.VectorTargetConfig{ObjectMeta: metav1.ObjectMeta{
		Namespace: "observability", Name: "old", CreationTimestamp: metav1.NewTime(time.Unix(100, 0)),
	}}
	newer := loggingv1alpha1.VectorTargetConfig{ObjectMeta: metav1.ObjectMeta{
		Namespace: "observability", Name: "new", CreationTimestamp: metav1.NewTime(time.Unix(200, 0)),
	}}
	configs := []loggingv1alpha1.VectorTargetConfig{old, newer}
	if newerDuplicate(configs, &old) {
		t.Fatal("oldest VectorTargetConfig was rejected")
	}
	if !newerDuplicate(configs, &newer) {
		t.Fatal("newer VectorTargetConfig was not rejected")
	}
}

func TestResolveTargetRequiresConfigMapMountAndHotReloadArgs(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	config := &loggingv1alpha1.VectorTargetConfig{
		ObjectMeta: metav1.ObjectMeta{Namespace: "observability", Name: "vector"},
		Spec: loggingv1alpha1.VectorTargetConfigSpec{
			Target:    loggingv1alpha1.VectorTarget{Namespace: "vector-system", Name: "agent"},
			ConfigMap: loggingv1alpha1.VectorTargetConfigMap{Name: "vector-config"},
		},
	}
	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: "vector-system", Name: "agent"},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "vector"}},
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "vector", Args: []string{"--config-dir", "/etc/vector", "--watch-config"}, VolumeMounts: []corev1.VolumeMount{{Name: "config", MountPath: "/etc/vector"}}}},
				Volumes:    []corev1.Volume{{Name: "config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "vector-config"}}}}},
			}},
		},
	}
	reconciler := &VectorTargetConfigReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(ds).Build(),
	}
	_, resolved, reason, _, err := reconciler.resolveTarget(context.Background(), config)
	if err != nil || !resolved {
		t.Fatalf("resolveTarget() = resolved %t, reason %q, err %v; want resolved", resolved, reason, err)
	}

	ds.Spec.Template.Spec.Containers[0].Args = []string{"--config-dir", "/etc/vector"}
	if err := reconciler.Update(context.Background(), ds); err != nil {
		t.Fatal(err)
	}
	_, resolved, reason, _, err = reconciler.resolveTarget(context.Background(), config)
	if err != nil || resolved || reason != "WatchConfigDisabled" {
		t.Fatalf("resolveTarget() = resolved %t, reason %q, err %v; want WatchConfigDisabled", resolved, reason, err)
	}

	ds.Spec.Template.Spec.Containers[0].Args = []string{"--watch-config"}
	if err := reconciler.Update(context.Background(), ds); err != nil {
		t.Fatal(err)
	}
	_, resolved, reason, _, err = reconciler.resolveTarget(context.Background(), config)
	if err != nil || resolved || reason != "ConfigDirNotEnabled" {
		t.Fatalf("resolveTarget() = resolved %t, reason %q, err %v; want ConfigDirNotEnabled", resolved, reason, err)
	}

	ds.Spec.Template.Spec.Containers[0].Args = []string{"--config-dir", "/etc/vector", "--watch-config"}
	ds.Spec.Template.Spec.Volumes = nil
	if err := reconciler.Update(context.Background(), ds); err != nil {
		t.Fatal(err)
	}
	_, resolved, reason, _, err = reconciler.resolveTarget(context.Background(), config)
	if err != nil || resolved || reason != "VolumeNotMounted" {
		t.Fatalf("resolveTarget() = resolved %t, reason %q, err %v; want VolumeNotMounted", resolved, reason, err)
	}
}

func TestConfigMapMounted(t *testing.T) {
	direct := corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "vector-config"}}}
	projected := corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
		{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "other"}}},
		{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "vector-config"}}},
	}}}
	tests := []struct {
		name                                string
		source                              corev1.VolumeSource
		mountName, mountPath, configMapName string
		want                                bool
	}{
		{"direct", direct, "config", "/etc/vector", "vector-config", true},
		{"projected with trailing slash", projected, "config", "/etc/vector/", "vector-config", true},
		{"different configmap", projected, "config", "/etc/vector", "another-config", false},
		{"wrong volume", projected, "other", "/etc/vector", "vector-config", false},
		{"wrong path", projected, "config", "/etc/other", "vector-config", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ds := &appsv1.DaemonSet{Spec: appsv1.DaemonSetSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Volumes:    []corev1.Volume{{Name: "config", VolumeSource: tt.source}},
				Containers: []corev1.Container{{VolumeMounts: []corev1.VolumeMount{{Name: tt.mountName, MountPath: tt.mountPath}}}},
			}}}}
			if got := configMapMounted(ds, tt.configMapName); got != tt.want {
				t.Errorf("configMapMounted() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestMarkMissingTargetConfigSetsPipelineAcceptedFalse(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := loggingv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "logs", Generation: 1},
		Spec: loggingv1alpha1.VectorPipelineSpec{TargetConfigRef: loggingv1alpha1.VectorTargetConfigReference{
			Namespace: "observability", Name: "vector",
		}},
	}
	apiClient := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&loggingv1alpha1.VectorPipeline{}, "spec.targetConfigKey", func(object client.Object) []string {
			return []string{"observability/vector"}
		}).
		WithStatusSubresource(&loggingv1alpha1.VectorPipeline{}).
		WithObjects(pipeline).Build()
	reconciler := &VectorTargetConfigReconciler{Client: apiClient}
	if err := reconciler.markMissingTargetConfig(context.Background(), types.NamespacedName{Namespace: "observability", Name: "vector"}); err != nil {
		t.Fatal(err)
	}
	got := &loggingv1alpha1.VectorPipeline{}
	if err := apiClient.Get(context.Background(), types.NamespacedName{Namespace: "apps", Name: "logs"}, got); err != nil {
		t.Fatal(err)
	}
	accepted := findCondition(got.Status.Conditions, "Accepted")
	if accepted == nil || accepted.Status != metav1.ConditionFalse || accepted.Reason != "TargetConfigNotFound" {
		t.Fatalf("Accepted condition = %#v, want TargetConfigNotFound False", accepted)
	}
}
