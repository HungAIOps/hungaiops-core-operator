package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// VectorTarget identifies the Vector DaemonSet managed by a target config.
type VectorTarget struct {
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// VectorTargetConfigMap identifies the ConfigMap created for the Vector chart.
type VectorTargetConfigMap struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// VectorTargetConfigSpec defines the Vector DaemonSet and base config.
type VectorTargetConfigSpec struct {
	Target    VectorTarget          `json:"target"`
	ConfigMap VectorTargetConfigMap `json:"configMap"`
	// VectorConfig is merged with the built-in defaults by top-level key.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	VectorConfig runtime.RawExtension `json:"vectorConfig,omitempty"`
	// AllowedNamespaces defaults to this resource's namespace when omitted or empty.
	// +optional
	AllowedNamespaces []string `json:"allowedNamespaces,omitempty"`
}

// VectorTargetConfigPipelineStatus reports one referencing pipeline.
type VectorTargetConfigPipelineStatus struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// VectorTargetConfigStatus reports the state of the generated Vector config.
type VectorTargetConfigStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions        []metav1.Condition `json:"conditions,omitempty"`
	ConfigMapName     string             `json:"configMapName,omitempty"`
	AppliedConfigHash string             `json:"appliedConfigHash,omitempty"`
	LastAppliedTime   *metav1.Time       `json:"lastAppliedTime,omitempty"`
	LastReloadTime    *metav1.Time       `json:"lastReloadTime,omitempty"`
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	Pipelines []VectorTargetConfigPipelineStatus `json:"pipelines,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=".spec.target.name"
// +kubebuilder:printcolumn:name="ConfigMap",type=string,JSONPath=".spec.configMap.name"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
// +kubebuilder:resource:scope=Namespaced
type VectorTargetConfig struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              VectorTargetConfigSpec   `json:"spec"`
	Status            VectorTargetConfigStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type VectorTargetConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []VectorTargetConfig `json:"items"`
}

func init() {
	SchemeBuilder.Register(&VectorTargetConfig{}, &VectorTargetConfigList{})
}
