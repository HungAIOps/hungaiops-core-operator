package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// PipelineSelector limits the logs to which a pipeline applies.
type PipelineSelector struct {
	// Labels are exact Kubernetes log-record label matches.
	Labels map[string]string `json:"labels,omitempty"`
	// Namespaces limits the Kubernetes namespaces represented by the logs.
	Namespaces []string `json:"namespaces,omitempty"`
}

// VectorComponent is one Vector transform.
type VectorComponent struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	Type   string   `json:"type"`
	Inputs []string `json:"inputs,omitempty"`
	// +kubebuilder:pruning:PreserveUnknownFields
	Config runtime.RawExtension `json:"config"`
}

// VectorSink is one Vector sink.
type VectorSink struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	Type string `json:"type"`
	// +kubebuilder:validation:MinItems=1
	Inputs []string `json:"inputs"`
	// +kubebuilder:pruning:PreserveUnknownFields
	Config runtime.RawExtension `json:"config"`
}

// VectorTargetConfigReference identifies the configuration used by a pipeline.
type VectorTargetConfigReference struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// Namespace defaults to the VectorPipeline namespace.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace,omitempty"`
}

// VectorPipelineSpec defines processing components for one target configuration.
type VectorPipelineSpec struct {
	// TargetConfigRef identifies the VectorTargetConfig used by this pipeline.
	TargetConfigRef VectorTargetConfigReference `json:"targetConfigRef"`
	// Priority controls merge order. Lower values are applied first.
	// +kubebuilder:default=100
	Priority int32 `json:"priority,omitempty"`
	// Selector limits the logs processed by this pipeline.
	Selector *PipelineSelector `json:"selector,omitempty"`
	// Transforms are processed in the order listed.
	// +listType=atomic
	Transforms []VectorComponent `json:"transforms,omitempty"`
	// Sinks receive transformed events.
	// +listType=atomic
	Sinks []VectorSink `json:"sinks,omitempty"`
}

// VectorPipelineStatus reports reconciliation state.
type VectorPipelineStatus struct {
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	AppliedConfigHash  string `json:"appliedConfigHash,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="TargetConfig",type=string,JSONPath=".spec.targetConfigRef.name"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
// +kubebuilder:resource:scope=Namespaced
type VectorPipeline struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              VectorPipelineSpec   `json:"spec"`
	Status            VectorPipelineStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type VectorPipelineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []VectorPipeline `json:"items"`
}

func init() {
	SchemeBuilder.Register(&VectorPipeline{}, &VectorPipelineList{})
}
