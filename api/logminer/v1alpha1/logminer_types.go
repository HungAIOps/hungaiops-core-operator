package v1alpha1

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type KafkaConfig struct {
	// +kubebuilder:validation:MinLength=1
	Brokers string `json:"brokers"`
	// +kubebuilder:default=raw-logs
	// +kubebuilder:validation:MinLength=1
	RawTopic string `json:"rawTopic,omitempty"`
	// +kubebuilder:default=log-misses
	// +kubebuilder:validation:MinLength=1
	MissTopic string `json:"missTopic,omitempty"`
	// +kubebuilder:default=log-miner-workers
	// +kubebuilder:validation:MinLength=1
	WorkerGroup string `json:"workerGroup,omitempty"`
	// +kubebuilder:default=log-miner-learners
	// +kubebuilder:validation:MinLength=1
	LearnerGroup string `json:"learnerGroup,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="has(self.url) != has(self.urlSecretKeyRef)",message="specify exactly one of url or urlSecretKeyRef"
// +kubebuilder:validation:XValidation:rule="!has(self.passwordSecretRef) || has(self.url)",message="passwordSecretRef requires url"
// +kubebuilder:validation:XValidation:rule="!has(self.urlSecretKeyRef) || (has(self.urlSecretKeyRef.name) && size(self.urlSecretKeyRef.name) > 0 && size(self.urlSecretKeyRef.key) > 0)",message="urlSecretKeyRef requires a name and key"
// +kubebuilder:validation:XValidation:rule="!has(self.passwordSecretRef) || (has(self.passwordSecretRef.name) && size(self.passwordSecretRef.name) > 0 && size(self.passwordSecretRef.key) > 0)",message="passwordSecretRef requires a name and key"
type RedisConfig struct {
	// URL is a redis:// or rediss:// endpoint without credentials.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^rediss?://[^/?#]+`
	URL string `json:"url,omitempty"`
	// URLSecretKeyRef selects a complete Redis URL from a Secret in the LogMiner namespace.
	URLSecretKeyRef *corev1.SecretKeySelector `json:"urlSecretKeyRef,omitempty"`
	// PasswordSecretRef selects the password for URL from a Secret in the LogMiner namespace.
	PasswordSecretRef *corev1.SecretKeySelector `json:"passwordSecretRef,omitempty"`
}
type DrainConfig struct {
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	SimTh *float64 `json:"simTh,omitempty"`
	// +kubebuilder:validation:Minimum=3
	Depth *int32 `json:"depth,omitempty"`
	// +kubebuilder:validation:Minimum=1
	MaxChildren *int32 `json:"maxChildren,omitempty"`
	// +kubebuilder:validation:Minimum=1
	MaxClusters *int32 `json:"maxClusters,omitempty"`
}
type MinerConfig struct {
	// +kubebuilder:validation:Enum=60
	BucketSeconds *int32 `json:"bucketSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	TTLSeconds *int32 `json:"ttlSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	BatchSize                *int32   `json:"batchSize,omitempty"`
	BatchSeconds             *float64 `json:"batchSeconds,omitempty"`
	MineLevels               []string `json:"mineLevels,omitempty"`
	StateSyncIntervalSeconds *float64 `json:"stateSyncIntervalSeconds,omitempty"`
	// +kubebuilder:validation:Enum=never;fallback;always
	FullSearchStrategy string `json:"fullSearchStrategy,omitempty"`
	// +kubebuilder:validation:Minimum=1
	SnapshotIntervalSeconds *int32                 `json:"snapshotIntervalSeconds,omitempty"`
	Drain                   DrainConfig            `json:"drain,omitempty"`
	ServiceOverrides        map[string]DrainConfig `json:"serviceOverrides,omitempty"`
	// +kubebuilder:validation:Minimum=1
	TemplateRetireAfterSeconds *int32 `json:"templateRetireAfterSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	RetireSweepIntervalSeconds *int32                       `json:"retireSweepIntervalSeconds,omitempty"`
	MaskingConfigMapKeyRef     *corev1.ConfigMapKeySelector `json:"maskingConfigMapKeyRef,omitempty"`
}
type MetricsConfig struct {
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=8000
	Port int32 `json:"port,omitempty"`
}
type DeploymentConfig struct {
	Strategy *appsv1.DeploymentStrategy `json:"strategy,omitempty"`
	// +kubebuilder:validation:Minimum=1
	ProgressDeadlineSeconds *int32                  `json:"progressDeadlineSeconds,omitempty"`
	PodTemplate             *corev1.PodTemplateSpec `json:"podTemplate,omitempty"`
}
type RoleConfig struct {
	// +kubebuilder:validation:Minimum=0
	Replicas   *int32           `json:"replicas,omitempty"`
	Deployment DeploymentConfig `json:"deployment,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="!has(self.kafka.rawTopic) || !has(self.kafka.missTopic) || self.kafka.rawTopic != self.kafka.missTopic",message="raw and miss topics must differ"
// +kubebuilder:validation:XValidation:rule="!has(self.kafka.workerGroup) || !has(self.kafka.learnerGroup) || self.kafka.workerGroup != self.kafka.learnerGroup",message="worker and learner groups must differ"
type LogMinerSpec struct {
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	ImagePullPolicy  corev1.PullPolicy             `json:"imagePullPolicy,omitempty"`
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	Kafka            KafkaConfig                   `json:"kafka"`
	Redis            RedisConfig                   `json:"redis"`
	Config           MinerConfig                   `json:"config,omitempty"`
	Metrics          MetricsConfig                 `json:"metrics,omitempty"`
	Worker           RoleConfig                    `json:"worker,omitempty"`
	Learner          RoleConfig                    `json:"learner,omitempty"`
}
type RoleStatus struct {
	DeploymentName    string `json:"deploymentName,omitempty"`
	DesiredReplicas   int32  `json:"desiredReplicas,omitempty"`
	ReadyReplicas     int32  `json:"readyReplicas,omitempty"`
	UpdatedReplicas   int32  `json:"updatedReplicas,omitempty"`
	AvailableReplicas int32  `json:"availableReplicas,omitempty"`
}
type LogMinerStatus struct {
	ObservedGeneration int64      `json:"observedGeneration,omitempty"`
	StateIdentity      string     `json:"stateIdentity,omitempty"`
	AppliedConfigHash  string     `json:"appliedConfigHash,omitempty"`
	Worker             RoleStatus `json:"worker,omitempty"`
	Learner            RoleStatus `json:"learner,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=lm
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
type LogMiner struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              LogMinerSpec   `json:"spec"`
	Status            LogMinerStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type LogMinerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []LogMiner `json:"items"`
}

func init() { SchemeBuilder.Register(&LogMiner{}, &LogMinerList{}) }
