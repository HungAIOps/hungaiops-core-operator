package logging

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	"github.com/example/rca-operator/internal/common"
	"github.com/example/rca-operator/internal/controller/logging/reload"
	"github.com/example/rca-operator/internal/controller/logging/render"
	"github.com/example/rca-operator/internal/controller/logging/targets"
	validateconfig "github.com/example/rca-operator/internal/controller/logging/validate"
	"github.com/prometheus/client_golang/prometheus"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type DaemonSetReconciler struct {
	client.Client
	APIReader        client.Reader
	Scheme           *runtime.Scheme
	Recorder         record.EventRecorder
	Validator        validateconfig.Runner
	HotReloadTimeout time.Duration
	debounceMu       sync.Mutex
	debounce         map[string]debounceState
}

type debounceState struct {
	fingerprint string
	until       time.Time
}

var (
	reconcileDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "rca_operator_reconcile_duration_seconds",
		Help: "Duration of logging DaemonSet reconciliations.",
	}, []string{"namespace", "daemonset"})
	validationFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rca_operator_validation_failures_total",
		Help: "Number of Vector config validation failures.",
	}, []string{"namespace", "daemonset"})
	reloadSuccesses = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rca_operator_reload_successes_total",
		Help: "Number of successful Vector config reloads.",
	}, []string{"namespace", "daemonset", "strategy"})
	reloadFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rca_operator_reload_failures_total",
		Help: "Number of failed Vector config reloads.",
	}, []string{"namespace", "daemonset", "strategy"})
	pipelineCount = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rca_operator_pipelines_per_daemonset",
		Help: "Number of accepted Vector pipelines for each DaemonSet.",
	}, []string{"namespace", "daemonset"})
)

func init() {
	metrics.Registry.MustRegister(reconcileDuration, validationFailures, reloadSuccesses, reloadFailures, pipelineCount)
}

// +kubebuilder:rbac:groups=apps,resources=daemonsets,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=configmaps;pods;events,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=logging.example.io,resources=vectorpipelines,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=logging.example.io,resources=vectorpipelines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=logging.example.io,resources=vectorpipelines/finalizers,verbs=update
func (r *DaemonSetReconciler) Reconcile(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
	started := time.Now()
	defer func() {
		reconcileDuration.WithLabelValues(request.Namespace, request.Name).Observe(time.Since(started).Seconds())
	}()

	logger := log.FromContext(ctx).WithValues("daemonset", request.NamespacedName)
	ds := &appsv1.DaemonSet{}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	if err := reader.Get(ctx, request.NamespacedName, ds); err != nil {
		if apierrors.IsNotFound(err) {
			if cleanupErr := r.cleanTarget(ctx, request.NamespacedName, metav1.ConditionFalse, "NotFound", "DaemonSet was not found"); cleanupErr != nil {
				return reconcile.Result{}, cleanupErr
			}
			return reconcile.Result{}, nil
		}
		return reconcile.Result{}, err
	}
	if ds.Labels[common.ManagedLabel] != "true" {
		if err := r.cleanTarget(ctx, request.NamespacedName, metav1.ConditionFalse, "NotManaged", "DaemonSet is not labeled as operator-managed"); err != nil {
			return reconcile.Result{}, err
		}
		return reconcile.Result{}, nil
	}

	pipelines, err := r.pipelinesForTarget(ctx, request.NamespacedName)
	if err != nil {
		return reconcile.Result{}, err
	}
	if requeueAfter, waiting := r.debouncePipelines(request.NamespacedName.String(), pipelines); waiting {
		return reconcile.Result{RequeueAfter: requeueAfter}, nil
	}
	active := make([]*loggingv1alpha1.VectorPipeline, 0, len(pipelines))
	for _, pipeline := range pipelines {
		if !pipeline.DeletionTimestamp.IsZero() {
			continue
		}
		if !targets.Allowed(ds, pipeline.Namespace) {
			message := fmt.Sprintf("pipeline namespace %q is not allowed by the DaemonSet", pipeline.Namespace)
			r.Recorder.Eventf(pipeline, corev1.EventTypeWarning, "NamespaceNotAllowed", "%s", message)
			r.setCondition(pipeline, ds.Namespace, ds.Name, "TargetResolved", metav1.ConditionTrue, "Resolved", "managed DaemonSet target resolved")
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Validated", metav1.ConditionFalse, "NamespaceNotAllowed", message)
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Applied", metav1.ConditionFalse, "NamespaceNotAllowed", message)
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Reloaded", metav1.ConditionFalse, "NamespaceNotAllowed", message)
			if err := r.updatePipelineStatus(ctx, pipeline, ds.Namespace, ds.Name); err != nil {
				return reconcile.Result{}, err
			}
			continue
		}
		active = append(active, pipeline)
		if !controllerutil.ContainsFinalizer(pipeline, common.PipelineFinalizer) {
			controllerutil.AddFinalizer(pipeline, common.PipelineFinalizer)
			if err := r.Update(ctx, pipeline); err != nil {
				return reconcile.Result{}, err
			}
		}
	}
	sort.Slice(active, func(i, j int) bool {
		if active[i].Spec.Priority != active[j].Spec.Priority {
			return active[i].Spec.Priority < active[j].Spec.Priority
		}
		if active[i].Namespace != active[j].Namespace {
			return active[i].Namespace < active[j].Namespace
		}
		return active[i].Name < active[j].Name
	})
	pipelineCount.WithLabelValues(ds.Namespace, ds.Name).Set(float64(len(active)))
	for _, pipeline := range active {
		r.setCondition(pipeline, ds.Namespace, ds.Name, "TargetResolved", metav1.ConditionTrue, "Resolved", "managed DaemonSet target resolved")
	}

	rendered, err := render.Render(active)
	if err != nil {
		return reconcile.Result{}, err
	}
	excluded, validationErr := validateconfig.Isolate(ctx, r.validator(), rendered.Files)
	if validationErr != nil {
		validationFailures.WithLabelValues(ds.Namespace, ds.Name).Inc()
		r.Recorder.Eventf(ds, corev1.EventTypeWarning, "ValidationFailed", "Rendered Vector config is invalid: %v", validationErr)
		logger.Error(validationErr, "Vector config validation failed; retaining last good config")
		for _, pipeline := range active {
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Validated", metav1.ConditionFalse, "ValidationFailed", validationErr.Error())
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Applied", metav1.ConditionFalse, "ValidationFailed", validationErr.Error())
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Reloaded", metav1.ConditionFalse, "ValidationFailed", validationErr.Error())
			if err := r.updatePipelineStatus(ctx, pipeline, ds.Namespace, ds.Name); err != nil {
				return reconcile.Result{}, err
			}
		}
		return reconcile.Result{RequeueAfter: 30 * time.Second}, nil
	}

	valid := make([]*loggingv1alpha1.VectorPipeline, 0, len(active))
	for _, pipeline := range active {
		filename := "pipeline-" + pipeline.Namespace + "-" + pipeline.Name + ".yaml"
		if invalid, found := excluded[filename]; found {
			validationFailures.WithLabelValues(ds.Namespace, ds.Name).Inc()
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Validated", metav1.ConditionFalse, "ValidationFailed", invalid.Error())
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Applied", metav1.ConditionFalse, "ValidationFailed", invalid.Error())
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Reloaded", metav1.ConditionFalse, "ValidationFailed", invalid.Error())
			if err := r.updatePipelineStatus(ctx, pipeline, ds.Namespace, ds.Name); err != nil {
				return reconcile.Result{}, err
			}
			r.Recorder.Eventf(pipeline, corev1.EventTypeWarning, "ValidationFailed", "Pipeline is excluded from %s/%s config: %v", ds.Namespace, ds.Name, invalid)
			continue
		}
		r.setCondition(pipeline, ds.Namespace, ds.Name, "Validated", metav1.ConditionTrue, "Valid", "Vector config validated")
		valid = append(valid, pipeline)
	}
	if len(excluded) > 0 {
		rendered, err = render.Render(valid)
		if err != nil {
			return reconcile.Result{}, err
		}
	}

	configMapName := ds.Name + "-rca-config"
	oldConfig := &corev1.ConfigMap{}
	oldFound := true
	if err := r.Get(ctx, types.NamespacedName{Namespace: ds.Namespace, Name: configMapName}, oldConfig); err != nil {
		if !apierrors.IsNotFound(err) {
			return reconcile.Result{}, err
		}
		oldFound = false
		oldConfig = &corev1.ConfigMap{}
	}
	if oldFound && oldConfig.Annotations[common.ConfigHashAnnotation] == rendered.Hash {
		for _, pipeline := range valid {
			r.setPipelineTarget(pipeline, ds.Namespace, ds.Name, "config already applied", rendered.Hash)
			if err := r.updatePipelineStatus(ctx, pipeline, ds.Namespace, ds.Name); err != nil {
				return reconcile.Result{}, err
			}
		}
		if err := r.finishDeletedPipelines(ctx, pipelines); err != nil {
			return reconcile.Result{}, err
		}
		return r.verifyReload(ctx, ds, valid, rendered.Hash, reload.RequestedStrategy(ds))
	}
	previousData := oldConfig.Data
	strategy := reload.EffectiveStrategy(reload.RequestedStrategy(ds), previousData, rendered.Files)
	if err := r.applyConfigMap(ctx, ds, configMapName, rendered.Files, rendered.Hash); err != nil {
		r.Recorder.Eventf(ds, corev1.EventTypeWarning, "ApplyFailed", "Failed to apply config: %v", err)
		return reconcile.Result{}, err
	}
	logger.Info("applied Vector config", "hash", rendered.Hash, "pipelineCount", len(valid), "configDir", targets.ConfigDir(ds))
	r.Recorder.Eventf(ds, corev1.EventTypeNormal, "ConfigApplied", "Applied Vector config hash %s for %d pipelines", rendered.Hash, len(valid))
	for _, pipeline := range active {
		if _, invalid := excluded["pipeline-"+pipeline.Namespace+"-"+pipeline.Name+".yaml"]; invalid {
			continue
		}
		r.setPipelineTarget(pipeline, ds.Namespace, ds.Name, "config applied", rendered.Hash)
		if err := r.updatePipelineStatus(ctx, pipeline, ds.Namespace, ds.Name); err != nil {
			return reconcile.Result{}, err
		}
	}
	if err := r.finishDeletedPipelines(ctx, pipelines); err != nil {
		return reconcile.Result{}, err
	}
	if strategy == reload.Rolling {
		if err := r.patchRollingChecksum(ctx, ds, rendered.Hash); err != nil {
			return reconcile.Result{}, err
		}
	}
	return r.verifyReload(ctx, ds, valid, rendered.Hash, strategy)
}

func (r *DaemonSetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &loggingv1alpha1.VectorPipeline{}, common.PipelineTargetIndex,
		func(object client.Object) []string {
			pipeline, ok := object.(*loggingv1alpha1.VectorPipeline)
			if !ok {
				return nil
			}
			return targets.Keys(pipeline)
		}); err != nil {
		return err
	}
	managed := predicate.NewPredicateFuncs(func(object client.Object) bool {
		return object.GetLabels()[common.ManagedLabel] == "true"
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&appsv1.DaemonSet{}, builder.WithPredicates(managed)).
		Watches(&loggingv1alpha1.VectorPipeline{}, pipelineEventHandler()).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(), &appsv1.DaemonSet{}, handler.OnlyControllerOwner())).
		WithOptions(controller.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}

func (r *DaemonSetReconciler) validator() validateconfig.Runner {
	if r.Validator != nil {
		return r.Validator
	}
	return validateconfig.VectorRunner{}
}

func (r *DaemonSetReconciler) pipelinesForTarget(ctx context.Context, key types.NamespacedName) ([]*loggingv1alpha1.VectorPipeline, error) {
	list := &loggingv1alpha1.VectorPipelineList{}
	if err := r.List(ctx, list, client.MatchingFields{common.PipelineTargetIndex: targets.Key(key.Namespace, key.Name)}); err != nil {
		return nil, err
	}
	pipelines := make([]*loggingv1alpha1.VectorPipeline, 0, len(list.Items))
	for i := range list.Items {
		pipelines = append(pipelines, &list.Items[i])
	}
	return pipelines, nil
}

func (r *DaemonSetReconciler) cleanTarget(ctx context.Context, key types.NamespacedName, status metav1.ConditionStatus, reason, message string) error {
	pipelines, err := r.pipelinesForTarget(ctx, key)
	if err != nil {
		return err
	}
	for _, pipeline := range pipelines {
		r.setCondition(pipeline, key.Namespace, key.Name, "TargetResolved", status, reason, message)
		r.setCondition(pipeline, key.Namespace, key.Name, "Applied", metav1.ConditionFalse, reason, message)
		r.setCondition(pipeline, key.Namespace, key.Name, "Reloaded", metav1.ConditionFalse, reason, message)
		r.Recorder.Eventf(pipeline, corev1.EventTypeWarning, reason, "%s", message)
		if err := r.updatePipelineStatus(ctx, pipeline, key.Namespace, key.Name); err != nil {
			return err
		}
	}
	configMap := &corev1.ConfigMap{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: key.Namespace, Name: key.Name + "-rca-config"}, configMap); err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
	} else if operatorOwnedConfigMap(configMap, key.Name) {
		if err := r.Delete(ctx, configMap); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return r.finishDeletedPipelines(ctx, pipelines)
}

func operatorOwnedConfigMap(configMap *corev1.ConfigMap, daemonSetName string) bool {
	if configMap.Labels[common.ManagedLabel] != "true" || configMap.Annotations[common.ConfigHashAnnotation] == "" {
		return false
	}
	for _, owner := range configMap.OwnerReferences {
		if owner.Kind == "DaemonSet" && owner.Name == daemonSetName && owner.Controller != nil && *owner.Controller {
			return true
		}
	}
	return false
}

func (r *DaemonSetReconciler) applyConfigMap(ctx context.Context, ds *appsv1.DaemonSet, name string, data map[string]string, hash string) error {
	configMap := &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ds.Namespace,
			Name:            name,
			Labels:          map[string]string{common.ManagedLabel: "true"},
			Annotations:     map[string]string{common.ConfigHashAnnotation: hash},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ds, appsv1.SchemeGroupVersion.WithKind("DaemonSet"))},
		},
		Data: data,
	}
	return r.Patch(ctx, configMap, client.Apply, client.FieldOwner(common.ConfigFieldManager), client.ForceOwnership)
}

func (r *DaemonSetReconciler) patchRollingChecksum(ctx context.Context, ds *appsv1.DaemonSet, hash string) error {
	patch := &appsv1.DaemonSet{
		TypeMeta:   metav1.TypeMeta{APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "DaemonSet"},
		ObjectMeta: metav1.ObjectMeta{Namespace: ds.Namespace, Name: ds.Name},
		Spec: appsv1.DaemonSetSpec{
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{
				Annotations: map[string]string{"checksum/config": hash},
			}},
		},
	}
	if err := r.Patch(ctx, patch, client.Apply, client.FieldOwner(common.ReloadFieldManager), client.ForceOwnership); err != nil {
		return err
	}
	r.Recorder.Eventf(ds, corev1.EventTypeNormal, "RollingReloadStarted", "Started rolling reload for config hash %s", hash)
	return nil
}

func (r *DaemonSetReconciler) verifyReload(ctx context.Context, ds *appsv1.DaemonSet, pipelines []*loggingv1alpha1.VectorPipeline, hash string, strategy reload.Strategy) (reconcile.Result, error) {
	ready := false
	switch strategy {
	case reload.Rolling:
		reader := r.APIReader
		if reader == nil {
			reader = r.Client
		}
		latest := &appsv1.DaemonSet{}
		if err := reader.Get(ctx, types.NamespacedName{Namespace: ds.Namespace, Name: ds.Name}, latest); err != nil {
			return reconcile.Result{}, err
		}
		ds = latest
		ready = ds.Status.ObservedGeneration >= ds.Generation &&
			ds.Status.UpdatedNumberScheduled >= ds.Status.DesiredNumberScheduled &&
			ds.Status.NumberAvailable >= ds.Status.DesiredNumberScheduled
		for _, pipeline := range pipelines {
			r.setPodCounts(pipeline, ds.Namespace, ds.Name, ds.Status.NumberReady, ds.Status.DesiredNumberScheduled)
		}
	default:
		selector, err := metav1.LabelSelectorAsSelector(ds.Spec.Selector)
		if err != nil {
			return reconcile.Result{}, err
		}
		pods := &corev1.PodList{}
		if err := r.List(ctx, pods, client.InNamespace(ds.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
			return reconcile.Result{}, err
		}
		desired := int(ds.Status.DesiredNumberScheduled)
		readyPods := 0
		for i := range pods.Items {
			if pods.Items[i].DeletionTimestamp.IsZero() &&
				pods.Items[i].Annotations[common.PodConfigHashAnnotation] == hash &&
				podIsReady(&pods.Items[i]) {
				readyPods++
			}
		}
		for _, pipeline := range pipelines {
			if !pipeline.DeletionTimestamp.IsZero() {
				continue
			}
			r.setPodCounts(pipeline, ds.Namespace, ds.Name, int32(readyPods), ds.Status.DesiredNumberScheduled)
		}
		ready = readyPods >= desired
	}
	if ready {
		logger := log.FromContext(ctx)
		reportSuccess := false
		for _, pipeline := range pipelines {
			if pipeline.DeletionTimestamp.IsZero() && !pipelineHasReloadedHash(pipeline, ds.Namespace, ds.Name, hash) {
				reportSuccess = true
				break
			}
		}
		if reportSuccess {
			reloadSuccesses.WithLabelValues(ds.Namespace, ds.Name, string(strategy)).Inc()
			r.Recorder.Eventf(ds, corev1.EventTypeNormal, "ConfigReloaded", "Vector config hash %s is active (%s)", hash, strategy)
			logger.Info("Vector config reload verified", "hash", hash, "strategy", strategy)
		}
		now := metav1.Now()
		for _, pipeline := range pipelines {
			if !pipeline.DeletionTimestamp.IsZero() {
				continue
			}
			newlyReloaded := !pipelineHasReloadedHash(pipeline, ds.Namespace, ds.Name, hash)
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Reloaded", metav1.ConditionTrue, "Reloaded", "Vector is running the applied config")
			if newlyReloaded {
				r.setReloadTime(pipeline, ds.Namespace, ds.Name, &now)
			}
			if err := r.updatePipelineStatus(ctx, pipeline, ds.Namespace, ds.Name); err != nil {
				return reconcile.Result{}, err
			}
		}
		if err := r.finishDeletedPipelines(ctx, pipelines); err != nil {
			return reconcile.Result{}, err
		}
		return reconcile.Result{}, nil
	}

	now := metav1.Now()
	timedOut := false
	timeout := r.HotReloadTimeout
	if timeout == 0 {
		timeout = time.Duration(common.DefaultReloadTimeoutSeconds) * time.Second
	}
	for _, pipeline := range pipelines {
		if !pipeline.DeletionTimestamp.IsZero() {
			continue
		}
		status := r.getPipelineTarget(pipeline, ds.Namespace, ds.Name)
		start := now
		if cond := findCondition(status.Conditions, "Reloaded"); cond != nil && (cond.Reason == "ReloadInProgress" || cond.Reason == "ReloadTimeout") {
			start = cond.LastTransitionTime
		}
		if now.Sub(start.Time) >= timeout {
			timedOut = true
			previous := findCondition(status.Conditions, "Reloaded")
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Reloaded", metav1.ConditionFalse, "ReloadTimeout", "timed out waiting for Vector to report the new config hash")
			if previous == nil || previous.Reason != "ReloadTimeout" {
				reloadFailures.WithLabelValues(ds.Namespace, ds.Name, string(strategy)).Inc()
			}
		} else {
			r.setCondition(pipeline, ds.Namespace, ds.Name, "Reloaded", metav1.ConditionFalse, "ReloadInProgress", "waiting for Vector to report the new config hash")
		}
		if err := r.updatePipelineStatus(ctx, pipeline, ds.Namespace, ds.Name); err != nil {
			return reconcile.Result{}, err
		}
	}
	if timedOut {
		r.Recorder.Eventf(ds, corev1.EventTypeWarning, "ReloadTimeout", "Timed out waiting for config hash %s", hash)
		log.FromContext(ctx).Error(fmt.Errorf("timed out waiting for Vector config hash %s", hash), "Vector config reload failed", "strategy", strategy)
		return reconcile.Result{RequeueAfter: 30 * time.Second}, nil
	}
	return reconcile.Result{RequeueAfter: 5 * time.Second}, nil
}

func (r *DaemonSetReconciler) finishDeletedPipelines(ctx context.Context, pipelines []*loggingv1alpha1.VectorPipeline) error {
	for _, pipeline := range pipelines {
		if pipeline.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(pipeline, common.PipelineFinalizer) {
			continue
		}
		allRemoved := true
		for _, target := range pipeline.Spec.Targets {
			configMap := &corev1.ConfigMap{}
			err := r.Get(ctx, types.NamespacedName{Namespace: target.Namespace, Name: target.Name + "-rca-config"}, configMap)
			if err == nil {
				if _, exists := configMap.Data["pipeline-"+pipeline.Namespace+"-"+pipeline.Name+".yaml"]; exists {
					allRemoved = false
					break
				}
			} else if !apierrors.IsNotFound(err) {
				return err
			}
		}
		if allRemoved {
			controllerutil.RemoveFinalizer(pipeline, common.PipelineFinalizer)
			if err := r.Update(ctx, pipeline); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *DaemonSetReconciler) setCondition(pipeline *loggingv1alpha1.VectorPipeline, namespace, name, conditionType string, status metav1.ConditionStatus, reason, message string) {
	target := r.getPipelineTarget(pipeline, namespace, name)
	common.SetCondition(&target.Conditions, metav1.Condition{
		Type: conditionType, Status: status, Reason: reason, Message: message,
		ObservedGeneration: pipeline.Generation, LastTransitionTime: metav1.Now(),
	})
	r.putPipelineTarget(pipeline, target)
	pipeline.Status.ObservedGeneration = pipeline.Generation
	r.aggregateReady(pipeline)
}

func (r *DaemonSetReconciler) setPipelineTarget(pipeline *loggingv1alpha1.VectorPipeline, namespace, name, message, hash string) {
	target := r.getPipelineTarget(pipeline, namespace, name)
	hashChanged := target.AppliedConfigHash != hash
	target.AppliedConfigHash = hash
	target.Message = message
	common.SetCondition(&target.Conditions, metav1.Condition{Type: "TargetResolved", Status: metav1.ConditionTrue, Reason: "Resolved", Message: "managed DaemonSet target resolved", ObservedGeneration: pipeline.Generation, LastTransitionTime: metav1.Now()})
	common.SetCondition(&target.Conditions, metav1.Condition{Type: "Validated", Status: metav1.ConditionTrue, Reason: "Valid", Message: "Vector config validated", ObservedGeneration: pipeline.Generation, LastTransitionTime: metav1.Now()})
	if hashChanged || findCondition(target.Conditions, "Applied") == nil || findCondition(target.Conditions, "Applied").Status != metav1.ConditionTrue {
		target.LastAppliedTime = ptrTime(metav1.Now())
	}
	common.SetCondition(&target.Conditions, metav1.Condition{Type: "Applied", Status: metav1.ConditionTrue, Reason: "Applied", Message: message, ObservedGeneration: pipeline.Generation, LastTransitionTime: metav1.Now()})
	r.putPipelineTarget(pipeline, target)
	pipeline.Status.ObservedGeneration = pipeline.Generation
	r.aggregateReady(pipeline)
}

func (r *DaemonSetReconciler) setPodCounts(pipeline *loggingv1alpha1.VectorPipeline, namespace, name string, ready, desired int32) {
	target := r.getPipelineTarget(pipeline, namespace, name)
	target.ReadyPods, target.DesiredPods = ready, desired
	r.putPipelineTarget(pipeline, target)
}

func (r *DaemonSetReconciler) setReloadTime(pipeline *loggingv1alpha1.VectorPipeline, namespace, name string, timestamp *metav1.Time) {
	target := r.getPipelineTarget(pipeline, namespace, name)
	target.LastReloadTime = timestamp
	r.putPipelineTarget(pipeline, target)
}

func (r *DaemonSetReconciler) getPipelineTarget(pipeline *loggingv1alpha1.VectorPipeline, namespace, name string) loggingv1alpha1.VectorPipelineTargetStatus {
	for _, target := range pipeline.Status.Targets {
		if target.Namespace == namespace && target.Name == name {
			return target
		}
	}
	return loggingv1alpha1.VectorPipelineTargetStatus{Namespace: namespace, Name: name}
}

func (r *DaemonSetReconciler) putPipelineTarget(pipeline *loggingv1alpha1.VectorPipeline, target loggingv1alpha1.VectorPipelineTargetStatus) {
	for i := range pipeline.Status.Targets {
		if pipeline.Status.Targets[i].Namespace == target.Namespace && pipeline.Status.Targets[i].Name == target.Name {
			pipeline.Status.Targets[i] = target
			sort.Slice(pipeline.Status.Targets, func(a, b int) bool {
				if pipeline.Status.Targets[a].Namespace != pipeline.Status.Targets[b].Namespace {
					return pipeline.Status.Targets[a].Namespace < pipeline.Status.Targets[b].Namespace
				}
				return pipeline.Status.Targets[a].Name < pipeline.Status.Targets[b].Name
			})
			return
		}
	}
	pipeline.Status.Targets = append(pipeline.Status.Targets, target)
	sort.Slice(pipeline.Status.Targets, func(a, b int) bool {
		if pipeline.Status.Targets[a].Namespace != pipeline.Status.Targets[b].Namespace {
			return pipeline.Status.Targets[a].Namespace < pipeline.Status.Targets[b].Namespace
		}
		return pipeline.Status.Targets[a].Name < pipeline.Status.Targets[b].Name
	})
}

func (r *DaemonSetReconciler) aggregateReady(pipeline *loggingv1alpha1.VectorPipeline) {
	allReady := len(pipeline.Spec.Targets) > 0
	for _, reference := range pipeline.Spec.Targets {
		target := r.getPipelineTarget(pipeline, reference.Namespace, reference.Name)
		for _, typeName := range []string{"Applied", "Reloaded"} {
			condition := findCondition(target.Conditions, typeName)
			if condition == nil || condition.Status != metav1.ConditionTrue {
				allReady = false
			}
		}
	}
	status, reason, message := metav1.ConditionFalse, "TargetsNotReady", "one or more targets are not applied and reloaded"
	if allReady {
		status, reason, message = metav1.ConditionTrue, "AllTargetsReady", "all targets are applied and reloaded"
	}
	common.SetCondition(&pipeline.Status.Conditions, metav1.Condition{Type: "Ready", Status: status, Reason: reason, Message: message, ObservedGeneration: pipeline.Generation, LastTransitionTime: metav1.Now()})
	pipeline.Status.TargetCount = int32(len(pipeline.Spec.Targets))
}

func (r *DaemonSetReconciler) updatePipelineStatus(ctx context.Context, pipeline *loggingv1alpha1.VectorPipeline, namespace, name string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &loggingv1alpha1.VectorPipeline{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		if latest.Generation != pipeline.Generation {
			return nil
		}
		previous := latest.DeepCopy()
		if latest.Status.Targets == nil {
			latest.Status.Targets = []loggingv1alpha1.VectorPipelineTargetStatus{}
		}
		if target := findTargetStatus(pipeline.Status.Targets, namespace, name); target != nil {
			r.putPipelineTarget(latest, *target)
		}
		currentTargets := make([]loggingv1alpha1.VectorPipelineTargetStatus, 0, len(latest.Status.Targets))
		for _, target := range latest.Status.Targets {
			if targets.References(latest, target.Namespace, target.Name) {
				currentTargets = append(currentTargets, target)
			}
		}
		latest.Status.Targets = currentTargets
		latest.Status.ObservedGeneration = pipeline.Status.ObservedGeneration
		r.aggregateReady(latest)
		if apiequality.Semantic.DeepEqual(previous.Status, latest.Status) {
			return nil
		}
		return r.Status().Update(ctx, latest)
	})
}

func findCondition(conditions []metav1.Condition, conditionType string) *metav1.Condition {
	for i := range conditions {
		if conditions[i].Type == conditionType {
			return &conditions[i]
		}
	}
	return nil
}

func ptrTime(value metav1.Time) *metav1.Time { return &value }

func findTargetStatus(targets []loggingv1alpha1.VectorPipelineTargetStatus, namespace, name string) *loggingv1alpha1.VectorPipelineTargetStatus {
	for i := range targets {
		if targets[i].Namespace == namespace && targets[i].Name == name {
			return &targets[i]
		}
	}
	return nil
}

func podIsReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func pipelineHasReloadedHash(pipeline *loggingv1alpha1.VectorPipeline, namespace, name, hash string) bool {
	for _, target := range pipeline.Status.Targets {
		if target.Namespace != namespace || target.Name != name || target.AppliedConfigHash != hash {
			continue
		}
		condition := findCondition(target.Conditions, "Reloaded")
		return condition != nil && condition.Status == metav1.ConditionTrue
	}
	return false
}

func (r *DaemonSetReconciler) debouncePipelines(key string, pipelines []*loggingv1alpha1.VectorPipeline) (time.Duration, bool) {
	if len(pipelines) == 0 {
		return 0, false
	}
	parts := make([]string, 0, len(pipelines))
	for _, pipeline := range pipelines {
		targetKeys := targets.Keys(pipeline)
		sort.Strings(targetKeys)
		parts = append(parts, fmt.Sprintf("%s/%s:%d:%s:%t", pipeline.Namespace, pipeline.Name, pipeline.Generation, strings.Join(targetKeys, ","), !pipeline.DeletionTimestamp.IsZero()))
	}
	sort.Strings(parts)
	fingerprint := strings.Join(parts, "|")
	now := time.Now()
	r.debounceMu.Lock()
	defer r.debounceMu.Unlock()
	if r.debounce == nil {
		r.debounce = make(map[string]debounceState)
	}
	state, exists := r.debounce[key]
	if !exists || state.fingerprint != fingerprint {
		r.debounce[key] = debounceState{fingerprint: fingerprint, until: now.Add(time.Duration(common.DebounceSeconds) * time.Second)}
		return time.Duration(common.DebounceSeconds) * time.Second, true
	}
	if now.Before(state.until) {
		return time.Until(state.until), true
	}
	return 0, false
}
