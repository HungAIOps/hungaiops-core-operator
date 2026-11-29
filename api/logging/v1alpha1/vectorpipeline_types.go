package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// VectorTarget identifies a DaemonSet managed by the operator.
type VectorTarget struct {
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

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

// VectorPipelineSpec defines ordered processing components for selected targets.
type VectorPipelineSpec struct {
	// Targets is required in phase 1. targetSelector is intentionally deferred.
	// +kubebuilder:validation:MinItems=1
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	Targets []VectorTarget `json:"targets"`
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

// VectorPipelineTargetStatus reports this pipeline's state for one DaemonSet.
type VectorPipelineTargetStatus struct {
	Namespace         string             `json:"namespace"`
	Name              string             `json:"name"`
	Conditions        []metav1.Condition `json:"conditions,omitempty"`
	AppliedConfigHash string             `json:"appliedConfigHash,omitempty"`
	LastAppliedTime   *metav1.Time       `json:"lastAppliedTime,omitempty"`
	LastReloadTime    *metav1.Time       `json:"lastReloadTime,omitempty"`
	ReadyPods         int32              `json:"readyPods,omitempty"`
	DesiredPods       int32              `json:"desiredPods,omitempty"`
	Message           string             `json:"message,omitempty"`
}

// VectorPipelineStatus reports reconciliation state.
type VectorPipelineStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	TargetCount        int32 `json:"targetCount,omitempty"`
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	Targets []VectorPipelineTargetStatus `json:"targets,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Targets",type=integer,JSONPath=".status.targetCount"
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
