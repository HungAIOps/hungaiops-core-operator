package logminer

import (
	"context"
	api "github.com/example/rca-operator/api/logminer/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func (r *Reconciler) references(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &api.LogMinerList{}
	if err := r.List(ctx, list, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	out := []reconcile.Request{}
	for _, m := range list.Items {
		match := false
		switch obj.(type) {
		case *corev1.Secret:
			for _, ref := range []*corev1.SecretKeySelector{m.Spec.Redis.URLSecretKeyRef, m.Spec.Redis.PasswordSecretRef} {
				if ref != nil && ref.Name == obj.GetName() {
					match = true
					break
				}
			}
		case *corev1.ConfigMap:
			match = m.Spec.Config.MaskingConfigMapKeyRef != nil && m.Spec.Config.MaskingConfigMapKeyRef.Name == obj.GetName()
		}
		if match {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: m.Namespace, Name: m.Name}})
		}
	}
	return out
}
