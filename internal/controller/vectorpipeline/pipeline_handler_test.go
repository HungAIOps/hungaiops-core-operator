package vectorpipeline

import (
	"testing"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestPipelineUpdateEnqueuesRemovedAndCurrentTargetConfigRefs(t *testing.T) {
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer queue.ShutDown()
	oldPipeline := &loggingv1alpha1.VectorPipeline{}
	oldPipeline.Namespace, oldPipeline.Name = "apps", "logs"
	oldPipeline.Spec.TargetConfigRef = loggingv1alpha1.VectorTargetConfigReference{
		Namespace: "vector-old", Name: "config",
	}
	newPipeline := oldPipeline.DeepCopy()
	newPipeline.Spec.TargetConfigRef = loggingv1alpha1.VectorTargetConfigReference{
		Namespace: "vector-new", Name: "config",
	}

	enqueuePipelineUpdate(queue, oldPipeline, newPipeline)
	if queue.Len() != 2 {
		t.Fatalf("queued %d requests, want old and new refs", queue.Len())
	}
	got := map[types.NamespacedName]bool{}
	for range 2 {
		request, shutdown := queue.Get()
		if shutdown {
			t.Fatal("queue shut down while requests remained")
		}
		got[request.NamespacedName] = true
		queue.Done(request)
	}
	if !got[types.NamespacedName{Namespace: "vector-old", Name: "config"}] ||
		!got[types.NamespacedName{Namespace: "vector-new", Name: "config"}] {
		t.Fatalf("queued refs = %v, want both old and new VectorTargetConfig", got)
	}
}
