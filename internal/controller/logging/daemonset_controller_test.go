package logging

import (
	"context"
	"testing"
	"time"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestAggregateReadyRequiresEveryTargetAppliedAndReloaded(t *testing.T) {
	tests := []struct {
		name      string
		targets   []loggingv1alpha1.VectorPipelineTargetStatus
		wantReady metav1.ConditionStatus
	}{
		{
			name:      "missing target condition",
			targets:   []loggingv1alpha1.VectorPipelineTargetStatus{readyTarget("agent-a", true, true)},
			wantReady: metav1.ConditionFalse,
		},
		{
			name: "one target not reloaded",
			targets: []loggingv1alpha1.VectorPipelineTargetStatus{
				readyTarget("agent-a", true, true),
				readyTarget("agent-b", true, false),
			},
			wantReady: metav1.ConditionFalse,
		},
		{
			name: "all targets ready",
			targets: []loggingv1alpha1.VectorPipelineTargetStatus{
				readyTarget("agent-a", true, true),
				readyTarget("agent-b", true, true),
			},
			wantReady: metav1.ConditionTrue,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pipeline := &loggingv1alpha1.VectorPipeline{
				ObjectMeta: metav1.ObjectMeta{Generation: 3},
				Spec: loggingv1alpha1.VectorPipelineSpec{Targets: []loggingv1alpha1.VectorTarget{
					{Namespace: "vector-system", Name: "agent-a"},
					{Namespace: "vector-system", Name: "agent-b"},
				}},
				Status: loggingv1alpha1.VectorPipelineStatus{Targets: tt.targets},
			}
			(&DaemonSetReconciler{}).aggregateReady(pipeline)
			condition := findCondition(pipeline.Status.Conditions, "Ready")
			if condition == nil || condition.Status != tt.wantReady {
				t.Fatalf("Ready condition = %#v, want status %q", condition, tt.wantReady)
			}
			if pipeline.Status.TargetCount != 2 {
				t.Fatalf("targetCount = %d, want 2", pipeline.Status.TargetCount)
			}
		})
	}
}

func TestDebounceWaitsForStablePipelineGeneration(t *testing.T) {
	reconciler := &DaemonSetReconciler{}
	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "logs", Generation: 1},
		Spec: loggingv1alpha1.VectorPipelineSpec{Targets: []loggingv1alpha1.VectorTarget{
			{Namespace: "agents", Name: "vector"},
		}},
	}

	delay, waiting := reconciler.debouncePipelines("agents/vector", []*loggingv1alpha1.VectorPipeline{pipeline})
	if !waiting || delay <= 0 {
		t.Fatalf("first pipeline change should start debounce, got delay=%s waiting=%t", delay, waiting)
	}
	state := reconciler.debounce["agents/vector"]
	state.until = time.Now().Add(-time.Second)
	reconciler.debounce["agents/vector"] = state
	if _, waiting := reconciler.debouncePipelines("agents/vector", []*loggingv1alpha1.VectorPipeline{pipeline}); waiting {
		t.Fatal("stable pipeline generation should proceed after debounce")
	}

	pipeline.Generation++
	if delay, waiting := reconciler.debouncePipelines("agents/vector", []*loggingv1alpha1.VectorPipeline{pipeline}); !waiting || delay <= 0 {
		t.Fatalf("new generation should restart debounce, got delay=%s waiting=%t", delay, waiting)
	}
}

func TestUpdatePipelineStatusMergesTargetsAndPrunesRemovedTargets(t *testing.T) {
	s := runtime.NewScheme()
	if err := appsv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := loggingv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}

	stored := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "observability", Name: "app", Generation: 1},
		Spec: loggingv1alpha1.VectorPipelineSpec{Targets: []loggingv1alpha1.VectorTarget{
			{Namespace: "agents", Name: "agent-b"},
			{Namespace: "agents", Name: "agent-c"},
		}},
		Status: loggingv1alpha1.VectorPipelineStatus{
			ObservedGeneration: 1,
			Targets: []loggingv1alpha1.VectorPipelineTargetStatus{
				readyTargetAt("agents", "agent-a", true, true),
				readyTargetAt("agents", "agent-b", true, false),
				readyTargetAt("agents", "agent-c", true, true),
			},
		},
	}
	apiClient := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&loggingv1alpha1.VectorPipeline{}).
		WithObjects(stored).
		Build()
	reconciler := &DaemonSetReconciler{Client: apiClient}

	stale := stored.DeepCopy()
	updatedTarget := readyTargetAt("agents", "agent-b", true, true)
	updatedTarget.Message = "new target status"
	reconciler.putPipelineTarget(stale, updatedTarget)
	if err := reconciler.updatePipelineStatus(context.Background(), stale, "agents", "agent-b"); err != nil {
		t.Fatal(err)
	}

	got := &loggingv1alpha1.VectorPipeline{}
	if err := apiClient.Get(context.Background(), types.NamespacedName{Namespace: stored.Namespace, Name: stored.Name}, got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.Targets) != 2 || got.Status.Targets[0].Name != "agent-b" || got.Status.Targets[1].Name != "agent-c" {
		t.Fatalf("status targets = %#v, want current targets agent-b and agent-c only", got.Status.Targets)
	}
	if got.Status.Targets[0].Message != "new target status" {
		t.Fatalf("agent-b status message = %q, want merged update", got.Status.Targets[0].Message)
	}
	if got.Status.Targets[1].Conditions[0].Status != metav1.ConditionTrue {
		t.Fatalf("agent-c status was lost during merge: %#v", got.Status.Targets[1])
	}
	ready := findCondition(got.Status.Conditions, "Ready")
	if ready == nil || ready.Status != metav1.ConditionTrue {
		t.Fatalf("Ready condition = %#v, want True", ready)
	}
}

func readyTarget(name string, applied, reloaded bool) loggingv1alpha1.VectorPipelineTargetStatus {
	return readyTargetAt("vector-system", name, applied, reloaded)
}

func readyTargetAt(namespace, name string, applied, reloaded bool) loggingv1alpha1.VectorPipelineTargetStatus {
	appliedStatus, reloadedStatus := metav1.ConditionFalse, metav1.ConditionFalse
	if applied {
		appliedStatus = metav1.ConditionTrue
	}
	if reloaded {
		reloadedStatus = metav1.ConditionTrue
	}
	now := metav1.Now()
	return loggingv1alpha1.VectorPipelineTargetStatus{
		Namespace: namespace,
		Name:      name,
		Conditions: []metav1.Condition{
			{Type: "Applied", Status: appliedStatus, Reason: "Test", Message: "test", LastTransitionTime: now},
			{Type: "Reloaded", Status: reloadedStatus, Reason: "Test", Message: "test", LastTransitionTime: now},
		},
	}
}
