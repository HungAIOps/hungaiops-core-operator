package logminer

import (
	"context"
	"net/url"
	"testing"

	api "github.com/example/rca-operator/api/logminer/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRenderAndProtectedFields(t *testing.T) {
	m := &api.LogMiner{ObjectMeta: metav1.ObjectMeta{Name: "miner", Namespace: "test"}, Spec: api.LogMinerSpec{Image: "image:v1", Kafka: api.KafkaConfig{Brokers: "kafka:9092"}, Redis: api.RedisConfig{URLSecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "redis"}, Key: "url"}}}}
	for _, role := range []string{"worker", "learner"} {
		d, err := deployment(m, role, api.RoleConfig{}, "hash", "1", corev1.EnvVar{Name: "LOGMINER_REDIS_URL"})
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
	m := &api.LogMiner{ObjectMeta: metav1.ObjectMeta{Name: "miner", Namespace: "test", UID: types.UID("one")}, Spec: api.LogMinerSpec{Image: "image:v1", Kafka: api.KafkaConfig{Brokers: "kafka:9092"}, Redis: api.RedisConfig{URLSecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "redis"}, Key: "url"}}}}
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
	env := d.Spec.Template.Spec.Containers[0].Env[0]
	if env.ValueFrom == nil || env.ValueFrom.SecretKeyRef == nil || env.ValueFrom.SecretKeyRef.Name != "redis" || env.ValueFrom.SecretKeyRef.Key != "url" {
		t.Fatalf("expected original URL Secret reference, got %#v", env)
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

func TestReconcileRedisURLAndPasswordRotation(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	_ = api.AddToScheme(s)
	_ = corev1.AddToScheme(s)
	_ = appsv1.AddToScheme(s)
	const endpoint = "rediss://redis:6379/4?socket_timeout=2"
	m := &api.LogMiner{
		ObjectMeta: metav1.ObjectMeta{Name: "miner", Namespace: "test", UID: types.UID("one")},
		Spec: api.LogMinerSpec{
			Image: "image:v1",
			Kafka: api.KafkaConfig{Brokers: "kafka:9092"},
			Redis: api.RedisConfig{URL: endpoint},
		},
	}
	password := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "redis-auth", Namespace: m.Namespace},
		Data:       map[string][]byte{"password": []byte("p@ss:word+%/ $(VAR)")},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(m).WithObjects(m, password).Build()
	r := &Reconciler{Client: c, Scheme: s}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: m.Name, Namespace: m.Namespace}}
	reconcile := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, req.NamespacedName, m); err != nil {
			t.Fatal(err)
		}
	}
	deploymentFor := func(role string) *appsv1.Deployment {
		t.Helper()
		d := &appsv1.Deployment{}
		if err := c.Get(ctx, types.NamespacedName{Name: "miner-" + role, Namespace: m.Namespace}, d); err != nil {
			t.Fatal(err)
		}
		return d
	}
	updateMiner := func() {
		t.Helper()
		if err := c.Update(ctx, m); err != nil {
			t.Fatal(err)
		}
	}

	reconcile()
	identity := m.Status.StateIdentity
	for _, role := range []string{"worker", "learner"} {
		env := deploymentFor(role).Spec.Template.Spec.Containers[0].Env[0]
		if env.Value != endpoint || env.ValueFrom != nil {
			t.Errorf("%s should use the direct Redis URL", role)
		}
	}

	m.Spec.Redis.PasswordSecretRef = &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: password.Name},
		Key:                  "password",
	}
	updateMiner()
	if requests := r.references(ctx, password); len(requests) != 1 || requests[0].NamespacedName != req.NamespacedName {
		t.Fatalf("password Secret should enqueue LogMiner, got %v", requests)
	}
	checkPassword := func() string {
		t.Helper()
		reconcile()
		generated := &corev1.Secret{}
		if err := c.Get(ctx, types.NamespacedName{Name: "miner-redis-url", Namespace: m.Namespace}, generated); err != nil {
			t.Fatal(err)
		}
		if !metav1.IsControlledBy(generated, m) {
			t.Fatal("generated Secret should be owned by LogMiner")
		}
		parsed, err := url.Parse(string(generated.Data["url"]))
		if err != nil {
			t.Fatal("generated Secret contains an invalid URL")
		}
		gotPassword, ok := parsed.User.Password()
		parsed.User = nil
		if !ok || gotPassword != string(password.Data["password"]) || parsed.String() != endpoint {
			t.Fatal("assembled URL should preserve the endpoint and encode the password")
		}
		for _, role := range []string{"worker", "learner"} {
			d := deploymentFor(role)
			env := d.Spec.Template.Spec.Containers[0].Env[0]
			if env.Value != "" || env.ValueFrom == nil || env.ValueFrom.SecretKeyRef == nil ||
				env.ValueFrom.SecretKeyRef.Name != generated.Name || env.ValueFrom.SecretKeyRef.Key != "url" {
				t.Errorf("%s should use the generated Redis URL Secret", role)
			}
			if d.Spec.Template.Annotations[prefix+"secret-version"] != generated.ResourceVersion {
				t.Errorf("%s should track the generated Secret version", role)
			}
		}
		if m.Status.StateIdentity != identity || meta.IsStatusConditionTrue(m.Status.Conditions, "Degraded") {
			t.Fatal("password changes should preserve the Redis destination")
		}
		return generated.ResourceVersion
	}
	firstVersion := checkPassword()
	if checkPassword() != firstVersion {
		t.Fatal("reconciling the same password should preserve the generated Secret version")
	}
	if err := c.Get(ctx, types.NamespacedName{Name: password.Name, Namespace: password.Namespace}, password); err != nil {
		t.Fatal(err)
	}
	password.Data["password"] = []byte("rotated")
	if err := c.Update(ctx, password); err != nil {
		t.Fatal(err)
	}
	if checkPassword() == firstVersion {
		t.Fatal("rotation should update the generated Secret version")
	}
	m.Spec.Redis.PasswordSecretRef = nil
	updateMiner()
	reconcile()
	for _, role := range []string{"worker", "learner"} {
		env := deploymentFor(role).Spec.Template.Spec.Containers[0].Env[0]
		if env.Value != endpoint || env.ValueFrom != nil {
			t.Errorf("%s should switch back to the direct Redis URL", role)
		}
	}
}
