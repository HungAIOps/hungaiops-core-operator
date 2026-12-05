package logminer

import (
	"context"
	api "github.com/example/rca-operator/api/logminer/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"testing"
)

func TestRenderAndProtectedFields(t *testing.T) {
	m := &api.LogMiner{ObjectMeta: metav1.ObjectMeta{Name: "miner", Namespace: "test"}, Spec: api.LogMinerSpec{Image: "image:v1", Kafka: api.KafkaConfig{Brokers: "kafka:9092"}, Redis: api.RedisConfig{URLSecretKeyRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "redis"}, Key: "url"}}}}
	for _, role := range []string{"worker", "learner"} {
		d, err := deployment(m, role, api.RoleConfig{}, "hash", "1")
		if err != nil {
			t.Fatal(err)
		}
		if *d.Spec.Replicas != 1 || d.Spec.Template.Spec.Containers[0].Args[3] != role {
			t.Fatal("incorrect role defaults")
		}
	}
	p := &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "log-miner", Env: []corev1.EnvVar{{Name: "LOGMINER_ROLE", Value: "learner"}}}}}}
	if validateTemplate(p) == nil {
		t.Fatal("reserved environment accepted")
	}
}
func TestReconcileAndBlockStateChange(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	_ = api.AddToScheme(s)
	_ = corev1.AddToScheme(s)
	_ = appsv1.AddToScheme(s)
	m := &api.LogMiner{ObjectMeta: metav1.ObjectMeta{Name: "miner", Namespace: "test", UID: types.UID("one")}, Spec: api.LogMinerSpec{Image: "image:v1", Kafka: api.KafkaConfig{Brokers: "kafka:9092"}, Redis: api.RedisConfig{URLSecretKeyRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "redis"}, Key: "url"}}}}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "redis", Namespace: "test"}, Data: map[string][]byte{"url": []byte("redis://redis:6379/0")}}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(m).WithObjects(m, secret).Build()
	r := &Reconciler{Client: c, Scheme: s}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "miner", Namespace: "test"}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	d := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Name: "miner-worker", Namespace: "test"}, d); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, req.NamespacedName, m); err != nil {
		t.Fatal(err)
	}
	m.Spec.Kafka.MissTopic = "different"
	if err := c.Update(ctx, m); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, req.NamespacedName, m); err != nil {
		t.Fatal(err)
	}
	if condition := meta.FindStatusCondition(m.Status.Conditions, "Ready"); condition == nil || condition.Reason != "MigrationRequired" {
		t.Fatalf("expected migration guard: %+v", m.Status.Conditions)
	}
}
