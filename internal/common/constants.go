package common

const (
	ManagedLabel                = "rca.example.io/vector-managed"
	ReloadStrategyKey           = "rca.example.io/reload-strategy"
	ConfigDirKey                = "rca.example.io/config-dir"
	AllowedNamespacesKey        = "rca.example.io/allowed-namespaces"
	ConfigHashAnnotation        = "rca.example.io/config-hash"
	PodConfigHashAnnotation     = "rca.example.io/config-hash"
	PipelineFinalizer           = "logging.example.io/vectorpipeline-finalizer"
	ConfigFieldManager          = "rca-operator"
	ReloadFieldManager          = "rca-operator-reload"
	PipelineTargetIndex         = "spec.targetKeys"
	DefaultConfigDir            = "/etc/vector"
	DefaultReloadTimeoutSeconds = 120
	DebounceSeconds             = 5
)
