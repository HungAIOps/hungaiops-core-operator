package targets

import (
	"reflect"
	"testing"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestAllowedDefaultsToTargetConfigNamespace(t *testing.T) {
	config := &loggingv1alpha1.VectorTargetConfig{ObjectMeta: metav1.ObjectMeta{Namespace: "observability"}}
	if !Allowed(config, "observability") || Allowed(config, "apps") {
		t.Fatal("empty allow-list must allow only the VectorTargetConfig namespace")
	}
	config.Spec.AllowedNamespaces = []string{"apps", "observability"}
	if !Allowed(config, "apps") || !Allowed(config, "observability") || Allowed(config, "other") {
		t.Fatal("explicit allow-list was not applied")
	}
}

func TestPipelineTargetConfigReferenceDefaultsNamespaceAndMapsRequest(t *testing.T) {
	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "apps"},
		Spec:       loggingv1alpha1.VectorPipelineSpec{TargetConfigRef: loggingv1alpha1.VectorTargetConfigReference{Name: "vector"}},
	}
	if got, want := TargetConfigKey(pipeline), "apps/vector"; got != want {
		t.Fatalf("TargetConfigKey() = %q, want %q", got, want)
	}
	wantRequests := []client.ObjectKey{{Namespace: "apps", Name: "vector"}}
	if got := TargetRequests(pipeline); !reflect.DeepEqual(got, wantRequests) {
		t.Fatalf("TargetRequests() = %v, want %v", got, wantRequests)
	}
	pipeline.Spec.TargetConfigRef.Namespace = "vector-system"
	if got, want := TargetConfigKey(pipeline), "vector-system/vector"; got != want {
		t.Fatalf("explicit TargetConfigKey() = %q, want %q", got, want)
	}
}

func TestTargetAndConfigMapKeys(t *testing.T) {
	config := &loggingv1alpha1.VectorTargetConfig{
		Spec: loggingv1alpha1.VectorTargetConfigSpec{
			Target:    loggingv1alpha1.VectorTarget{Namespace: "vector-system", Name: "agent"},
			ConfigMap: loggingv1alpha1.VectorTargetConfigMap{Name: "vector-config"},
		},
	}
	if got, want := TargetKey(config), "vector-system/agent"; got != want {
		t.Fatalf("TargetKey() = %q, want %q", got, want)
	}
	if got, want := ConfigMapKey(config), "vector-system/vector-config"; got != want {
		t.Fatalf("ConfigMapKey() = %q, want %q", got, want)
	}
}
