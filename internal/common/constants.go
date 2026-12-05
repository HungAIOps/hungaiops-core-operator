package common

const (
	ConfigHashAnnotation        = "rca.example.io/config-hash"
	PodConfigHashAnnotation     = "rca.example.io/config-hash"
	TargetConfigFinalizer       = "logging.hungaiops.io/vectortargetconfig-finalizer"
	ConfigFieldManager          = "rca-operator"
	PipelineTargetConfigIndex   = "spec.targetConfigKey"
	TargetConfigTargetIndex     = "spec.target"
	TargetConfigMapIndex        = "spec.configMapKey"
	DefaultReloadTimeoutSeconds = 120
	DebounceSeconds             = 5
)
