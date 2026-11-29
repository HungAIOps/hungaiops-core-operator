package targets

import (
	"reflect"
	"testing"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestAllowedDefaultsToSameNamespaceAndParsesAnnotation(t *testing.T) {
	ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Namespace: "agents"}}
	if !Allowed(ds, "agents") || Allowed(ds, "apps") {
		t.Fatal("empty allow-list must allow only the DaemonSet namespace")
	}
	ds.Annotations = map[string]string{"rca.example.io/allowed-namespaces": "apps, observability "}
	if !Allowed(ds, "apps") || !Allowed(ds, "observability") || Allowed(ds, "other") {
		t.Fatal("explicit allow-list was not parsed correctly")
	}
}

func TestTargetKeysAndRequestsMapEveryTarget(t *testing.T) {
	pipeline := &loggingv1alpha1.VectorPipeline{
		Spec: loggingv1alpha1.VectorPipelineSpec{Targets: []loggingv1alpha1.VectorTarget{
			{Namespace: "vector-a", Name: "agent"},
			{Namespace: "vector-b", Name: "agent"},
		}},
	}
	wantKeys := []string{"vector-a/agent", "vector-b/agent"}
	if got := Keys(pipeline); !reflect.DeepEqual(got, wantKeys) {
		t.Fatalf("Keys() = %v, want %v", got, wantKeys)
	}
	wantRequests := []client.ObjectKey{
		{Namespace: "vector-a", Name: "agent"},
		{Namespace: "vector-b", Name: "agent"},
	}
	if got := TargetRequests(pipeline); !reflect.DeepEqual(got, wantRequests) {
		t.Fatalf("TargetRequests() = %v, want %v", got, wantRequests)
	}
	if !References(pipeline, "vector-b", "agent") || References(pipeline, "vector-a", "other") {
		t.Fatal("References() did not match namespace/name precisely")
	}
}

func TestConfigDirUsesAnnotationOrDefault(t *testing.T) {
	ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"rca.example.io/config-dir": " /custom/vector "}}}
	if got := ConfigDir(ds); got != "/custom/vector" {
		t.Fatalf("ConfigDir() = %q, want trimmed annotation", got)
	}
	ds.Annotations = nil
	if got := ConfigDir(ds); got != "/etc/vector" {
		t.Fatalf("ConfigDir() = %q, want default", got)
	}
}
