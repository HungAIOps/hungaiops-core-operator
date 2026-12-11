package logminer

import (
	"context"
	"fmt"
	"net/url"
	"reflect"
	"strings"

	api "github.com/example/rca-operator/api/logminer/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/yaml"
)

const prefix = "logminer.hungaiops.io/"

type Reconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=logminer.hungaiops.io,resources=logminers,verbs=get;list;watch
// +kubebuilder:rbac:groups=logminer.hungaiops.io,resources=logminers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=create;update

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &api.LogMiner{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	original := m.DeepCopy()
	m.Status.ObservedGeneration = m.Generation
	fail := func(reason string, err error) (ctrl.Result, error) {
		meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse, Reason: reason, Message: err.Error(), ObservedGeneration: m.Generation})
		meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "Degraded", Status: metav1.ConditionTrue, Reason: reason, Message: err.Error(), ObservedGeneration: m.Generation})
		meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "Progressing", Status: metav1.ConditionFalse, Reason: reason, Message: err.Error(), ObservedGeneration: m.Generation})
		if reason == "InvalidConfig" {
			meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "ConfigValid", Status: metav1.ConditionFalse, Reason: reason, Message: err.Error(), ObservedGeneration: m.Generation})
		}
		if reason == "ReferenceNotFound" {
			meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "DependenciesResolved", Status: metav1.ConditionFalse, Reason: reason, Message: err.Error(), ObservedGeneration: m.Generation})
		}
		if !reflect.DeepEqual(original.Status, m.Status) {
			if e := r.Status().Update(ctx, m); e != nil {
				return ctrl.Result{}, e
			}
		}
		return ctrl.Result{}, nil
	}
	c := config(m)
	if m.Spec.Metrics.Port == 0 {
		c["metrics_port"] = int32(8000)
	}
	if err := validate(m, c); err != nil {
		return fail("InvalidConfig", err)
	}
	redis := m.Spec.Redis
	rawURL := redis.URL
	ref := redis.URLSecretKeyRef
	if redis.PasswordSecretRef != nil {
		ref = redis.PasswordSecretRef
	}
	secretVersion := ""
	var secretValue []byte
	if ref != nil {
		secret := &corev1.Secret{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: ref.Name}, secret); err != nil {
			if apierrors.IsNotFound(err) {
				return fail("ReferenceNotFound", fmt.Errorf("Redis Secret not found"))
			}
			return ctrl.Result{}, err
		}
		var ok bool
		secretValue, ok = secret.Data[ref.Key]
		if !ok {
			return fail("ReferenceNotFound", fmt.Errorf("Redis Secret key not found"))
		}
		secretVersion = secret.ResourceVersion
		if redis.URLSecretKeyRef != nil {
			rawURL = string(secretValue)
		}
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "redis" && u.Scheme != "rediss") || u.Host == "" {
		return fail("InvalidConfig", fmt.Errorf("Redis URL must be a redis or rediss URL with a host"))
	}
	destination := u.Scheme + "://" + u.Host + u.EscapedPath() + "?" + u.RawQuery
	redisEnv := corev1.EnvVar{Name: "LOGMINER_REDIS_URL"}
	var redisURLSecret *corev1.Secret
	if redis.URLSecretKeyRef != nil {
		redisEnv.ValueFrom = &corev1.EnvVarSource{SecretKeyRef: redis.URLSecretKeyRef.DeepCopy()}
	} else {
		query, err := url.ParseQuery(u.RawQuery)
		if err != nil || u.Hostname() == "" {
			return fail("InvalidConfig", fmt.Errorf("invalid Redis URL"))
		}
		if u.User != nil || query.Has("username") || query.Has("password") {
			return fail("InvalidConfig", fmt.Errorf("Redis url must omit credentials"))
		}
		// Keep dollar signs literal when Kubernetes expands environment values.
		redisEnv.Value = strings.ReplaceAll(rawURL, "$", "$$")
		if redis.PasswordSecretRef != nil {
			if len(secretValue) == 0 {
				return fail("InvalidConfig", fmt.Errorf("Redis password Secret key is empty"))
			}
			u.User = url.UserPassword("", string(secretValue))
			redisURLSecret = &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name(m.Name, "redis-url"), Namespace: m.Namespace},
				Data:       map[string][]byte{"url": []byte(u.String())},
			}
			redisEnv.Value = ""
			redisEnv.ValueFrom = &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: redisURLSecret.Name},
				Key:                  "url",
			}}
		}
	}
	data := map[string]string{}
	mask := ""
	if ref := m.Spec.Config.MaskingConfigMapKeyRef; ref != nil {
		source := &corev1.ConfigMap{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: ref.Name}, source); err != nil {
			if apierrors.IsNotFound(err) {
				return fail("ReferenceNotFound", fmt.Errorf("masking ConfigMap not found"))
			}
			return ctrl.Result{}, err
		}
		var ok bool
		mask, ok = source.Data[ref.Key]
		if !ok {
			return fail("ReferenceNotFound", fmt.Errorf("masking ConfigMap key not found"))
		}
		var rules []struct {
			Regex string `json:"regex_pattern"`
			Mask  string `json:"mask_with"`
		}
		if len(mask) > 262144 || yaml.UnmarshalStrict([]byte(mask), &rules) != nil || rules == nil {
			return fail("InvalidConfig", fmt.Errorf("invalid masking rules"))
		}
		for _, rule := range rules {
			if rule.Regex == "" || rule.Mask == "" {
				return fail("InvalidConfig", fmt.Errorf("masking rules require regex_pattern and mask_with"))
			}
		}
		data["masks.yaml"] = mask
		c["masking_file"] = "/etc/log-miner/masks.yaml"
	}
	sensitive := map[string]any{"brokers": c["kafka_brokers"], "raw": c["raw_topic"], "miss": c["miss_topic"], "worker": c["worker_group"], "learner": c["learner_group"], "drain": c["drain"], "overrides": c["service_overrides"], "mask": mask, "destination": destination}
	guard := digest(sensitive)
	if m.Status.StateIdentity != "" && m.Status.StateIdentity != guard {
		return fail("MigrationRequired", fmt.Errorf("state-sensitive configuration changed; migration is required"))
	}
	cmName := name(m.Name, "config")
	old := &corev1.ConfigMap{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: cmName}, old); err == nil {
		if !metav1.IsControlledBy(old, m) {
			return fail("OwnershipConflict", fmt.Errorf("config map already exists"))
		}
		if old.Annotations[prefix+"state-identity"] != "" && old.Annotations[prefix+"state-identity"] != guard {
			return fail("MigrationRequired", fmt.Errorf("state-sensitive configuration changed; migration is required"))
		}
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	b, err := yaml.Marshal(c)
	if err != nil {
		return ctrl.Result{}, err
	}
	data["config.yaml"] = string(b)
	hash := digest(data)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: cmName, Namespace: m.Namespace, Annotations: map[string]string{prefix + "state-identity": guard}}, Data: data}
	deps := make([]*appsv1.Deployment, 0, 2)
	for _, pair := range []struct {
		role string
		cfg  api.RoleConfig
	}{{"worker", m.Spec.Worker}, {"learner", m.Spec.Learner}} {
		d, e := deployment(m, pair.role, pair.cfg, hash, secretVersion, redisEnv)
		if e != nil {
			return fail("InvalidConfig", e)
		}
		deps = append(deps, d)
	}
	// Validate all ownership before modifying any resource.
	objects := []client.Object{cm, deps[0], deps[1], &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name(m.Name, "worker"), Namespace: m.Namespace}}, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name(m.Name, "learner"), Namespace: m.Namespace}}}
	if redisURLSecret != nil {
		objects = append(objects, redisURLSecret)
	}
	for _, obj := range objects {
		existing := obj.DeepCopyObject().(client.Object)
		e := r.Get(ctx, client.ObjectKeyFromObject(obj), existing)
		if e == nil && !metav1.IsControlledBy(existing, m) {
			return fail("OwnershipConflict", fmt.Errorf("%s is not owned by LogMiner", obj.GetName()))
		}
		if e != nil && !apierrors.IsNotFound(e) {
			return ctrl.Result{}, e
		}
	}
	if m.Status.StateIdentity == "" {
		m.Status.StateIdentity = guard
		if err := r.Status().Update(ctx, m); err != nil {
			return ctrl.Result{}, err
		}
		original = m.DeepCopy()
	}
	if redisURLSecret != nil {
		if err := r.put(ctx, m, redisURLSecret); err != nil {
			return ctrl.Result{}, err
		}
		for _, d := range deps {
			d.Spec.Template.Annotations[prefix+"secret-version"] = redisURLSecret.ResourceVersion
		}
	}
	if err = r.put(ctx, m, cm); err != nil {
		return ctrl.Result{}, err
	}
	ready := true
	for i, d := range deps {
		role := []string{"worker", "learner"}[i]
		if err = r.put(ctx, m, d); err != nil {
			return ctrl.Result{}, err
		}
		port := m.Spec.Metrics.Port
		if port == 0 {
			port = 8000
		}
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: d.Name, Namespace: m.Namespace}, Spec: corev1.ServiceSpec{Selector: d.Spec.Selector.MatchLabels, Ports: []corev1.ServicePort{{Name: "metrics", Port: port, TargetPort: intstr.FromString("metrics")}}}}
		if err = r.put(ctx, m, svc); err != nil {
			return ctrl.Result{}, err
		}
		actual := &appsv1.Deployment{}
		if err = r.Get(ctx, client.ObjectKeyFromObject(d), actual); err != nil {
			return ctrl.Result{}, err
		}
		st := api.RoleStatus{DeploymentName: d.Name, DesiredReplicas: *d.Spec.Replicas, ReadyReplicas: actual.Status.ReadyReplicas, UpdatedReplicas: actual.Status.UpdatedReplicas, AvailableReplicas: actual.Status.AvailableReplicas}
		if role == "worker" {
			m.Status.Worker = st
		} else {
			m.Status.Learner = st
		}
		if st.DesiredReplicas == 0 || actual.Status.ObservedGeneration < actual.Generation || st.UpdatedReplicas != st.DesiredReplicas || st.AvailableReplicas != st.DesiredReplicas {
			ready = false
		}
	}
	m.Status.AppliedConfigHash = hash
	status := metav1.ConditionFalse
	reason := "RolloutInProgress"
	message := "Deployments are not converged"
	if ready {
		status = metav1.ConditionTrue
		reason = "WorkloadsAvailable"
		message = "Both Deployments are available"
	}
	if m.Status.Worker.DesiredReplicas == 0 || m.Status.Learner.DesiredReplicas == 0 {
		reason = "RolePaused"
		message = "At least one role is paused"
	}
	meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "ConfigValid", Status: metav1.ConditionTrue, Reason: "Validated", Message: "Configuration validated", ObservedGeneration: m.Generation})
	meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "DependenciesResolved", Status: metav1.ConditionTrue, Reason: "ReferencesResolved", Message: "Referenced objects exist", ObservedGeneration: m.Generation})
	meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "Degraded", Status: metav1.ConditionFalse, Reason: "Reconciled", Message: "No reconciliation error", ObservedGeneration: m.Generation})
	progressing := metav1.ConditionTrue
	if ready {
		progressing = metav1.ConditionFalse
	}
	meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "Progressing", Status: progressing, Reason: reason, Message: message, ObservedGeneration: m.Generation})
	meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{Type: "Ready", Status: status, Reason: reason, Message: message, ObservedGeneration: m.Generation})
	if !reflect.DeepEqual(original.Status, m.Status) {
		return ctrl.Result{}, r.Status().Update(ctx, m)
	}
	return ctrl.Result{}, nil
}
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&api.LogMiner{}).Owns(&appsv1.Deployment{}).Owns(&corev1.Service{}).Owns(&corev1.ConfigMap{}).Owns(&corev1.Secret{}).Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.references)).Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(r.references)).Complete(r)
}
