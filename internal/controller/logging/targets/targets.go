package targets

import (
	"strings"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	"github.com/example/rca-operator/internal/common"
	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func Key(namespace, name string) string { return namespace + "/" + name }

func Keys(pipeline *loggingv1alpha1.VectorPipeline) []string {
	keys := make([]string, 0, len(pipeline.Spec.Targets))
	for _, target := range pipeline.Spec.Targets {
		keys = append(keys, Key(target.Namespace, target.Name))
	}
	return keys
}

func Allowed(ds *appsv1.DaemonSet, pipelineNamespace string) bool {
	raw, found := ds.Annotations[common.AllowedNamespacesKey]
	if !found || strings.TrimSpace(raw) == "" {
		return ds.Namespace == pipelineNamespace
	}
	for _, namespace := range strings.Split(raw, ",") {
		if strings.TrimSpace(namespace) == pipelineNamespace {
			return true
		}
	}
	return false
}

func ConfigDir(ds *appsv1.DaemonSet) string {
	if dir := strings.TrimSpace(ds.Annotations[common.ConfigDirKey]); dir != "" {
		return dir
	}
	return common.DefaultConfigDir
}

func References(pipeline *loggingv1alpha1.VectorPipeline, namespace, name string) bool {
	key := Key(namespace, name)
	for _, targetKey := range Keys(pipeline) {
		if targetKey == key {
			return true
		}
	}
	return false
}

func TargetRequests(target client.Object) []client.ObjectKey {
	if pipeline, ok := target.(*loggingv1alpha1.VectorPipeline); ok {
		keys := make([]client.ObjectKey, 0, len(pipeline.Spec.Targets))
		for _, ref := range pipeline.Spec.Targets {
			keys = append(keys, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name})
		}
		return keys
	}
	return nil
}
