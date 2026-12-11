package logminer

import (
	"context"
	"encoding/json"
	"fmt"
	api "github.com/example/rca-operator/api/logminer/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"reflect"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func (r *Reconciler) put(ctx context.Context, owner *api.LogMiner, desired client.Object) error {
	current := desired.DeepCopyObject().(client.Object)
	err := r.Get(ctx, client.ObjectKeyFromObject(desired), current)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err == nil && !metav1.IsControlledBy(current, owner) {
		return fmt.Errorf("resource %s already exists and is not owned by LogMiner", desired.GetName())
	}
	if err := controllerutil.SetControllerReference(owner, desired, r.Scheme); err != nil {
		return err
	}
	if apierrors.IsNotFound(err) {
		return r.Create(ctx, desired)
	}
	// Compare managed fields before updating to avoid self-triggered reconcile loops.
	switch want := desired.(type) {
	case *corev1.Secret:
		got := current.(*corev1.Secret)
		if reflect.DeepEqual(want.Data, got.Data) {
			want.ResourceVersion = got.ResourceVersion
			return nil
		}
	case *corev1.ConfigMap:
		got := current.(*corev1.ConfigMap)
		if reflect.DeepEqual(want.Data, got.Data) && reflect.DeepEqual(want.Annotations, got.Annotations) {
			return nil
		}
	case *appsv1.Deployment:
		got := current.(*appsv1.Deployment)
		if apiequality.Semantic.DeepDerivative(want.Spec, got.Spec) {
			return nil
		}
	case *corev1.Service:
		got := current.(*corev1.Service)
		if apiequality.Semantic.DeepDerivative(want.Spec.Selector, got.Spec.Selector) && apiequality.Semantic.DeepDerivative(want.Spec.Ports, got.Spec.Ports) {
			return nil
		}
	}
	desired.SetResourceVersion(current.GetResourceVersion())
	if s, ok := desired.(*corev1.Service); ok {
		old := current.(*corev1.Service)
		s.Spec.ClusterIP = old.Spec.ClusterIP
		s.Spec.ClusterIPs = old.Spec.ClusterIPs
		s.Spec.IPFamilies = old.Spec.IPFamilies
		s.Spec.IPFamilyPolicy = old.Spec.IPFamilyPolicy
	}
	return r.Update(ctx, desired)
}
func deployment(m *api.LogMiner, role string, rc api.RoleConfig, hash, secretVersion string, redisEnv corev1.EnvVar) (*appsv1.Deployment, error) {
	labels := map[string]string{prefix + "instance": digest(m.Name)[:16], prefix + "role": role}
	replicas := value(rc.Replicas, int32(1))
	deadline := value(rc.Deployment.ProgressDeadlineSeconds, int32(600))
	grace := int64(120)
	maxUnavailable := intstr.FromInt(0)
	maxSurge := intstr.FromInt(1)
	strategy := appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType, RollingUpdate: &appsv1.RollingUpdateDeployment{MaxUnavailable: &maxUnavailable, MaxSurge: &maxSurge}}
	if rc.Deployment.Strategy != nil {
		strategy = *rc.Deployment.Strategy.DeepCopy()
		if strategy.Type == "" {
			strategy.Type = appsv1.RollingUpdateDeploymentStrategyType
		}
		if strategy.Type == appsv1.RollingUpdateDeploymentStrategyType {
			if strategy.RollingUpdate == nil {
				strategy.RollingUpdate = &appsv1.RollingUpdateDeployment{}
			}
			if strategy.RollingUpdate.MaxUnavailable == nil {
				strategy.RollingUpdate.MaxUnavailable = &maxUnavailable
			}
			if strategy.RollingUpdate.MaxSurge == nil {
				strategy.RollingUpdate.MaxSurge = &maxSurge
			}
		}
	}
	pull := m.Spec.ImagePullPolicy
	if pull == "" {
		pull = corev1.PullIfNotPresent
	}
	port := m.Spec.Metrics.Port
	if port == 0 {
		port = 8000
	}
	template := corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{prefix + "config-hash": hash, prefix + "secret-version": secretVersion}}, Spec: corev1.PodSpec{TerminationGracePeriodSeconds: &grace, ImagePullSecrets: m.Spec.ImagePullSecrets, Volumes: []corev1.Volume{{Name: "logminer-config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: name(m.Name, "config")}}}}}, Containers: []corev1.Container{{Name: "log-miner", Image: m.Spec.Image, ImagePullPolicy: pull, Command: []string{"log-miner"}, Args: []string{"--config", "/etc/log-miner/config.yaml", "--role", role}, Env: []corev1.EnvVar{redisEnv}, Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: port}}, VolumeMounts: []corev1.VolumeMount{{Name: "logminer-config", MountPath: "/etc/log-miner", ReadOnly: true}}}}}}
	if rc.Deployment.PodTemplate != nil {
		base, _ := json.Marshal(template)
		patch, _ := json.Marshal(rc.Deployment.PodTemplate)
		merged, err := strategicpatch.StrategicMergePatch(base, patch, corev1.PodTemplateSpec{})
		if err != nil {
			return nil, err
		}
		if err = json.Unmarshal(merged, &template); err != nil {
			return nil, err
		}
	}
	return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name(m.Name, role), Namespace: m.Namespace}, Spec: appsv1.DeploymentSpec{Replicas: &replicas, ProgressDeadlineSeconds: &deadline, Strategy: strategy, Selector: &metav1.LabelSelector{MatchLabels: labels}, Template: template}}, nil
}
