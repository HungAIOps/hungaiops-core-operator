package vectorpipeline

import (
	"context"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	"github.com/example/rca-operator/internal/controller/vectorpipeline/targets"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func pipelineEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueuePipeline(queue, e.Object)
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueuePipelineUpdate(queue, e.ObjectOld, e.ObjectNew)
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueuePipeline(queue, e.Object)
		},
		GenericFunc: func(_ context.Context, e event.TypedGenericEvent[client.Object], queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueuePipeline(queue, e.Object)
		},
	}
}

func enqueuePipelineUpdate(queue workqueue.TypedRateLimitingInterface[reconcile.Request], oldObject, newObject client.Object) {
	enqueuePipeline(queue, oldObject)
	enqueuePipeline(queue, newObject)
}

func enqueuePipeline(queue workqueue.TypedRateLimitingInterface[reconcile.Request], object client.Object) {
	pipeline, ok := object.(*loggingv1alpha1.VectorPipeline)
	if !ok {
		return
	}
	for _, key := range targets.TargetRequests(pipeline) {
		queue.Add(reconcile.Request{NamespacedName: types.NamespacedName(key)})
	}
}
