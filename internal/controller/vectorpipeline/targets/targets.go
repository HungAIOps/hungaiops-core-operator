package targets

import (
	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func Key(namespace, name string) string { return namespace + "/" + name }

func TargetConfigKey(pipeline *loggingv1alpha1.VectorPipeline) string {
	namespace := pipeline.Spec.TargetConfigRef.Namespace
	if namespace == "" {
		namespace = pipeline.Namespace
	}
	return Key(namespace, pipeline.Spec.TargetConfigRef.Name)
}

func TargetRequests(pipeline *loggingv1alpha1.VectorPipeline) []client.ObjectKey {
	if pipeline.Spec.TargetConfigRef.Name == "" {
		return nil
	}
	namespace := pipeline.Spec.TargetConfigRef.Namespace
	if namespace == "" {
		namespace = pipeline.Namespace
	}
	return []client.ObjectKey{{Namespace: namespace, Name: pipeline.Spec.TargetConfigRef.Name}}
}

func TargetKey(config *loggingv1alpha1.VectorTargetConfig) string {
	return Key(config.Spec.Target.Namespace, config.Spec.Target.Name)
}

func ConfigMapKey(config *loggingv1alpha1.VectorTargetConfig) string {
	return Key(config.Spec.Target.Namespace, config.Spec.ConfigMap.Name)
}

func Allowed(config *loggingv1alpha1.VectorTargetConfig, pipelineNamespace string) bool {
	if len(config.Spec.AllowedNamespaces) == 0 {
		return config.Namespace == pipelineNamespace
	}
	for _, namespace := range config.Spec.AllowedNamespaces {
		if namespace == pipelineNamespace {
			return true
		}
	}
	return false
}
