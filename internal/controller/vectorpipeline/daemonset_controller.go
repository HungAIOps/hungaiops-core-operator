package vectorpipeline

import (
	"context"
	"fmt"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	"github.com/example/rca-operator/internal/common"
	"github.com/example/rca-operator/internal/controller/vectorpipeline/reload"
	"github.com/example/rca-operator/internal/controller/vectorpipeline/render"
	"github.com/example/rca-operator/internal/controller/vectorpipeline/targets"
	validateconfig "github.com/example/rca-operator/internal/controller/vectorpipeline/validate"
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
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type VectorTargetConfigReconciler struct {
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

type pipelineOutcome struct {
	pipeline       *loggingv1alpha1.VectorPipeline
	accepted       bool
	acceptedReason string
	message        string
	applied        bool
	reloaded       bool
	reloadReason   string
	reloadMessage  string
	hash           string
}

var (
	reconcileDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "rca_operator_reconcile_duration_seconds",
		Help: "Duration of VectorTargetConfig reconciliations.",
	}, []string{"namespace", "daemonset"})
	validationFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rca_operator_validation_failures_total",
		Help: "Number of Vector config validation failures.",
	}, []string{"namespace", "daemonset"})
	reloadSuccesses = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rca_operator_reload_successes_total",
		Help: "Number of successful Vector config reloads.",
	}, []string{"namespace", "daemonset"})
	reloadFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "rca_operator_reload_failures_total",
		Help: "Number of failed Vector config reloads.",
	}, []string{"namespace", "daemonset"})
	pipelineCount = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "rca_operator_pipelines_per_daemonset",
		Help: "Number of accepted Vector pipelines for each DaemonSet.",
	}, []string{"namespace", "daemonset"})
)

func init() {
	metrics.Registry.MustRegister(reconcileDuration, validationFailures, reloadSuccesses, reloadFailures, pipelineCount)
}

func (r *VectorTargetConfigReconciler) Reconcile(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
	started := time.Now()
	defer func() {
		reconcileDuration.WithLabelValues(request.Namespace, request.Name).Observe(time.Since(started).Seconds())
	}()

	logger := log.FromContext(ctx).WithValues("targetConfig", request.NamespacedName)
	config := &loggingv1alpha1.VectorTargetConfig{}
	if err := r.Get(ctx, request.NamespacedName, config); err != nil {
		if apierrors.IsNotFound(err) {
			return reconcile.Result{}, r.markMissingTargetConfig(ctx, request.NamespacedName)
		}
		return reconcile.Result{}, err
	}
	if !config.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, r.finalizeTargetConfig(ctx, config)
	}
	if !controllerutil.ContainsFinalizer(config, common.TargetConfigFinalizer) {
		controllerutil.AddFinalizer(config, common.TargetConfigFinalizer)
		if err := r.Update(ctx, config); err != nil {
			return reconcile.Result{}, err
		}
		return reconcile.Result{}, nil
	}

	targetKey := targets.TargetKey(config)
	configs, err := r.targetConfigsForDaemonSet(ctx, targetKey)
	if err != nil {
		return reconcile.Result{}, err
	}
	if duplicate := newerDuplicate(configs, config); duplicate {
		message := fmt.Sprintf("another VectorTargetConfig already manages DaemonSet %s", targetKey)
		setConfigCondition(config, "TargetResolved", metav1.ConditionFalse, "DuplicateTarget", message)
		setConfigCondition(config, "Validated", metav1.ConditionFalse, "DuplicateTarget", message)
		setConfigCondition(config, "Applied", metav1.ConditionFalse, "DuplicateTarget", message)
		setConfigCondition(config, "Reloaded", metav1.ConditionFalse, "DuplicateTarget", message)
		setConfigCondition(config, "Ready", metav1.ConditionFalse, "DuplicateTarget", message)
		outcomes, err := r.pipelineOutcomes(ctx, config)
		if err != nil {
			return reconcile.Result{}, err
		}
		for i := range outcomes {
			outcomes[i].accepted = false
			outcomes[i].acceptedReason = "DuplicateTarget"
			outcomes[i].message = message
		}
		if err := r.persistPipelineOutcomes(ctx, config, outcomes, false, false, false, message); err != nil {
			return reconcile.Result{}, err
		}
		if err := r.updateTargetConfigStatus(ctx, config); err != nil {
			return reconcile.Result{}, err
		}
		return reconcile.Result{RequeueAfter: 30 * time.Second}, nil
	}

	pipelines, err := r.pipelinesForTargetConfig(ctx, request.NamespacedName)
	if err != nil {
		return reconcile.Result{}, err
	}
	if requeueAfter, waiting := r.debouncePipelines(request.NamespacedName.String(), pipelines); waiting {
		return reconcile.Result{RequeueAfter: requeueAfter}, nil
	}

	ds, targetResolved, targetReason, targetMessage, err := r.resolveTarget(ctx, config)
	if err != nil {
		return reconcile.Result{}, err
	}
	setConfigCondition(config, "TargetResolved", conditionStatus(targetResolved), targetReason, targetMessage)

	outcomes := make([]pipelineOutcome, 0, len(pipelines))
	active := make([]*loggingv1alpha1.VectorPipeline, 0, len(pipelines))
	for i := range pipelines {
		pipeline := &pipelines[i]
		if !pipeline.DeletionTimestamp.IsZero() {
			continue
		}
		outcome := pipelineOutcome{pipeline: pipeline}
		if !targets.Allowed(config, pipeline.Namespace) {
			outcome.acceptedReason = "NamespaceNotAllowed"
			outcome.message = fmt.Sprintf("pipeline namespace %q is not allowed by VectorTargetConfig %s/%s", pipeline.Namespace, config.Namespace, config.Name)
			outcomes = append(outcomes, outcome)
			continue
		}
		outcome.accepted = true
		outcome.acceptedReason = "Accepted"
		outcome.message = "pipeline is allowed by VectorTargetConfig"
		outcomes = append(outcomes, outcome)
		active = append(active, pipeline)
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
	vectorConfig, err := render.ResolveVectorConfig(config.Spec.VectorConfig)
	if err != nil {
		validationFailures.WithLabelValues(config.Spec.Target.Namespace, config.Spec.Target.Name).Inc()
		message := fmt.Sprintf("invalid vectorConfig: %v", err)
		setConfigCondition(config, "Validated", metav1.ConditionFalse, "InvalidVectorConfig", message)
		setConfigCondition(config, "Applied", metav1.ConditionFalse, "InvalidVectorConfig", message)
		setConfigCondition(config, "Reloaded", metav1.ConditionFalse, "InvalidVectorConfig", message)
		setConfigCondition(config, "Ready", metav1.ConditionFalse, "InvalidVectorConfig", message)
		for i := range outcomes {
			if outcomes[i].accepted {
				outcomes[i].accepted = false
				outcomes[i].acceptedReason = "InvalidVectorConfig"
				outcomes[i].message = message
			}
		}
		if err := r.persistPipelineOutcomes(ctx, config, outcomes, false, false, false, message); err != nil {
			return reconcile.Result{}, err
		}
		if err := r.updateTargetConfigStatus(ctx, config); err != nil {
			return reconcile.Result{}, err
		}
		return reconcile.Result{RequeueAfter: 30 * time.Second}, nil
	}

	valid := make([]*loggingv1alpha1.VectorPipeline, 0, len(active))
	for _, pipeline := range active {
		tentative := append(append([]*loggingv1alpha1.VectorPipeline(nil), valid...), pipeline)
		if _, renderErr := render.Render(vectorConfig, tentative); renderErr != nil {
			r.setPipelineOutcome(outcomes, pipeline, false, "InvalidPipeline", renderErr.Error())
			continue
		}
		valid = append(valid, pipeline)
	}
	rendered, err := render.Render(vectorConfig, valid)
	if err != nil {
		return reconcile.Result{}, err
	}
	excluded, validationErr := validateconfig.Isolate(ctx, r.validator(), rendered.Files)
	if validationErr != nil {
		validationFailures.WithLabelValues(config.Spec.Target.Namespace, config.Spec.Target.Name).Inc()
		message := fmt.Sprintf("merged Vector config is invalid: %v", validationErr)
		logger.Error(validationErr, "Vector config validation failed; retaining last good ConfigMap")
		setConfigCondition(config, "Validated", metav1.ConditionFalse, "ValidationFailed", message)
		setConfigCondition(config, "Applied", metav1.ConditionFalse, "ValidationFailed", message)
		setConfigCondition(config, "Reloaded", metav1.ConditionFalse, "ValidationFailed", message)
		setConfigCondition(config, "Ready", metav1.ConditionFalse, "ValidationFailed", message)
		for _, pipeline := range valid {
			r.setPipelineOutcome(outcomes, pipeline, false, "ValidationFailed", message)
		}
		if err := r.persistPipelineOutcomes(ctx, config, outcomes, false, false, false, message); err != nil {
			return reconcile.Result{}, err
		}
		if err := r.updateTargetConfigStatus(ctx, config); err != nil {
			return reconcile.Result{}, err
		}
		return reconcile.Result{RequeueAfter: 30 * time.Second}, nil
	}

	valid = valid[:0]
	for _, pipeline := range active {
		filename := pipelineFilename(pipeline)
		if validationMessage, failed := excluded[filename]; failed {
			validationFailures.WithLabelValues(config.Spec.Target.Namespace, config.Spec.Target.Name).Inc()
			r.setPipelineOutcome(outcomes, pipeline, false, "ValidationFailed", validationMessage.Error())
			r.eventf(pipeline, corev1.EventTypeWarning, "ValidationFailed", "Pipeline excluded from %s/%s config: %v", config.Namespace, config.Name, validationMessage)
			continue
		}
		if outcome := findPipelineOutcome(outcomes, pipeline); outcome != nil && outcome.accepted {
			valid = append(valid, pipeline)
		}
	}
	rendered, err = render.Render(vectorConfig, valid)
	if err != nil {
		return reconcile.Result{}, err
	}
	pipelineCount.WithLabelValues(config.Spec.Target.Namespace, config.Spec.Target.Name).Set(float64(len(valid)))
	setConfigCondition(config, "Validated", metav1.ConditionTrue, "Valid", "Vector config validated; invalid pipelines are isolated")

	configMapKey := types.NamespacedName{Namespace: config.Spec.Target.Namespace, Name: config.Spec.ConfigMap.Name}
	oldConfigMap := &corev1.ConfigMap{}
	oldFound := true
	if err := r.Get(ctx, configMapKey, oldConfigMap); err != nil {
		if !apierrors.IsNotFound(err) {
			return reconcile.Result{}, err
		}
		oldFound = false
		oldConfigMap = &corev1.ConfigMap{}
	}
	restartRequired := oldFound && reload.RestartRequired(oldConfigMap.Data, rendered.Files)
	if previous := findCondition(config.Status.Conditions, "RestartRequired"); previous != nil && previous.Status == metav1.ConditionTrue {
		restartRequired = true
	}
	configMapChanged := !oldFound || oldConfigMap.Annotations[common.ConfigHashAnnotation] != rendered.Hash ||
		!apiequality.Semantic.DeepEqual(oldConfigMap.Data, rendered.Files)
	if configMapChanged {
		if err := r.applyConfigMap(ctx, config, rendered.Files, rendered.Hash); err != nil {
			r.eventf(config, corev1.EventTypeWarning, "ApplyFailed", "Failed to apply ConfigMap: %v", err)
			return reconcile.Result{}, err
		}
		logger.Info("applied Vector config", "hash", rendered.Hash, "pipelineCount", len(valid), "configMap", configMapKey)
		r.eventf(config, corev1.EventTypeNormal, "ConfigApplied", "Applied Vector config hash %s for %d pipelines", rendered.Hash, len(valid))
	}
	previousHash := config.Status.AppliedConfigHash
	config.Status.ConfigMapName = config.Spec.ConfigMap.Name
	config.Status.AppliedConfigHash = rendered.Hash
	if previousHash != rendered.Hash || configMapChanged {
		now := metav1.Now()
		config.Status.LastAppliedTime = &now
	}
	setConfigCondition(config, "Applied", metav1.ConditionTrue, "Applied", "Vector ConfigMap applied")
	for _, pipeline := range valid {
		if outcome := findPipelineOutcome(outcomes, pipeline); outcome != nil {
			outcome.applied = true
			outcome.hash = rendered.Hash
		}
	}
	for i := range outcomes {
		if !outcomes[i].accepted {
			continue
		}
		outcomes[i].applied = false
		outcomes[i].accepted = false
		outcomes[i].acceptedReason = "ValidationFailed"
		outcomes[i].message = "pipeline was not included in the validated configuration"
	}
	for _, pipeline := range valid {
		if outcome := findPipelineOutcome(outcomes, pipeline); outcome != nil {
			outcome.accepted = true
			outcome.acceptedReason = "Accepted"
			outcome.message = "pipeline config validated and applied"
		}
	}

	previousReloadCondition := findCondition(config.Status.Conditions, "Reloaded")
	wasReloaded := previousReloadCondition != nil && previousReloadCondition.Status == metav1.ConditionTrue
	reloaded, reloadReason, reloadMessage, requeueAfter, err := r.verifyHotReload(ctx, ds, targetResolved, rendered.Hash, config)
	if err != nil {
		return reconcile.Result{}, err
	}
	setConfigCondition(config, "Reloaded", conditionStatus(reloaded), reloadReason, reloadMessage)
	if reloaded {
		restartRequired = false
	}
	if restartRequired {
		setConfigCondition(config, "RestartRequired", metav1.ConditionTrue, "NonReloadableChange", "data_dir, api, or sources changed; restart Vector to apply these settings")
	} else {
		setConfigCondition(config, "RestartRequired", metav1.ConditionFalse, "NotRequired", "changes can be applied by hot reload")
	}
	if reloaded && !wasReloaded {
		now := metav1.Now()
		config.Status.LastReloadTime = &now
		reloadSuccesses.WithLabelValues(config.Spec.Target.Namespace, config.Spec.Target.Name).Inc()
		r.eventf(config, corev1.EventTypeNormal, "ConfigReloaded", "Vector config hash %s is active", rendered.Hash)
	}
	for i := range outcomes {
		outcomes[i].reloaded = outcomes[i].accepted && outcomes[i].applied && reloaded
		outcomes[i].reloadReason = reloadReason
		outcomes[i].reloadMessage = reloadMessage
	}
	config.Status.ObservedGeneration = config.Generation
	ready := targetResolved && reloaded
	setConfigCondition(config, "Ready", conditionStatus(ready), readyReason(ready, targetReason, reloadReason), readyMessage(ready, targetMessage, reloadMessage))
	if err := r.persistPipelineOutcomes(ctx, config, outcomes, targetResolved, true, reloaded, reloadMessage); err != nil {
		return reconcile.Result{}, err
	}
	if err := r.updateTargetConfigStatus(ctx, config); err != nil {
		return reconcile.Result{}, err
	}
	if !reloaded && reloadReason == "ReloadTimeout" &&
		(previousReloadCondition == nil || previousReloadCondition.Reason != "ReloadTimeout") {
		reloadFailures.WithLabelValues(config.Spec.Target.Namespace, config.Spec.Target.Name).Inc()
		r.eventf(config, corev1.EventTypeWarning, "ReloadTimeout", "Timed out waiting for Vector config hash %s", rendered.Hash)
	}
	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

func (r *VectorTargetConfigReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &loggingv1alpha1.VectorPipeline{}, common.PipelineTargetConfigIndex,
		func(object client.Object) []string {
			pipeline, ok := object.(*loggingv1alpha1.VectorPipeline)
			if !ok || pipeline.Spec.TargetConfigRef.Name == "" {
				return nil
			}
			return []string{targets.TargetConfigKey(pipeline)}
		}); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &loggingv1alpha1.VectorTargetConfig{}, common.TargetConfigTargetIndex,
		func(object client.Object) []string {
			config, ok := object.(*loggingv1alpha1.VectorTargetConfig)
			if !ok || config.Spec.Target.Namespace == "" || config.Spec.Target.Name == "" {
				return nil
			}
			return []string{targets.TargetKey(config)}
		}); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &loggingv1alpha1.VectorTargetConfig{}, common.TargetConfigMapIndex,
		func(object client.Object) []string {
			config, ok := object.(*loggingv1alpha1.VectorTargetConfig)
			if !ok || config.Spec.Target.Namespace == "" || config.Spec.ConfigMap.Name == "" {
				return nil
			}
			return []string{targets.ConfigMapKey(config)}
		}); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&loggingv1alpha1.VectorTargetConfig{}).
		Watches(&loggingv1alpha1.VectorTargetConfig{}, r.duplicateTargetEventHandler()).
		Watches(&loggingv1alpha1.VectorPipeline{}, pipelineEventHandler()).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(r.mapConfigMapToTargetConfigs)).
		Watches(&appsv1.DaemonSet{}, handler.EnqueueRequestsFromMapFunc(r.mapDaemonSetToTargetConfigs)).
		WithOptions(controller.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}

func (r *VectorTargetConfigReconciler) duplicateTargetEventHandler() handler.EventHandler {
	enqueueMatching := func(ctx context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request], object client.Object) {
		config, ok := object.(*loggingv1alpha1.VectorTargetConfig)
		if !ok || config.Spec.Target.Namespace == "" || config.Spec.Target.Name == "" {
			return
		}
		configs := &loggingv1alpha1.VectorTargetConfigList{}
		if err := r.List(ctx, configs, client.MatchingFields{common.TargetConfigTargetIndex: targets.TargetKey(config)}); err != nil {
			ctrl.Log.Error(err, "unable to map VectorTargetConfig event to duplicate targets")
			return
		}
		for i := range configs.Items {
			queue.Add(reconcile.Request{NamespacedName: types.NamespacedName{Namespace: configs.Items[i].Namespace, Name: configs.Items[i].Name}})
		}
	}
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, evt event.TypedCreateEvent[client.Object], queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueueMatching(ctx, queue, evt.Object)
		},
		UpdateFunc: func(ctx context.Context, evt event.TypedUpdateEvent[client.Object], queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueueMatching(ctx, queue, evt.ObjectOld)
			enqueueMatching(ctx, queue, evt.ObjectNew)
		},
		DeleteFunc: func(ctx context.Context, evt event.TypedDeleteEvent[client.Object], queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueueMatching(ctx, queue, evt.Object)
		},
		GenericFunc: func(ctx context.Context, evt event.TypedGenericEvent[client.Object], queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueueMatching(ctx, queue, evt.Object)
		},
	}
}

func (r *VectorTargetConfigReconciler) mapConfigMapToTargetConfigs(ctx context.Context, object client.Object) []reconcile.Request {
	configs := &loggingv1alpha1.VectorTargetConfigList{}
	if err := r.List(ctx, configs, client.MatchingFields{common.TargetConfigMapIndex: targets.Key(object.GetNamespace(), object.GetName())}); err != nil {
		log.FromContext(ctx).Error(err, "unable to map ConfigMap event to VectorTargetConfig")
		return nil
	}
	requests := make([]reconcile.Request, 0, len(configs.Items))
	for i := range configs.Items {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: configs.Items[i].Namespace, Name: configs.Items[i].Name}})
	}
	return requests
}

func (r *VectorTargetConfigReconciler) mapDaemonSetToTargetConfigs(ctx context.Context, object client.Object) []reconcile.Request {
	configs := &loggingv1alpha1.VectorTargetConfigList{}
	if err := r.List(ctx, configs, client.MatchingFields{common.TargetConfigTargetIndex: targets.Key(object.GetNamespace(), object.GetName())}); err != nil {
		log.FromContext(ctx).Error(err, "unable to map DaemonSet event to VectorTargetConfig")
		return nil
	}
	requests := make([]reconcile.Request, 0, len(configs.Items))
	for i := range configs.Items {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: configs.Items[i].Namespace, Name: configs.Items[i].Name}})
	}
	return requests
}

func (r *VectorTargetConfigReconciler) validator() validateconfig.Runner {
	if r.Validator != nil {
		return r.Validator
	}
	return validateconfig.VectorRunner{}
}

func (r *VectorTargetConfigReconciler) targetConfigsForDaemonSet(ctx context.Context, key string) ([]loggingv1alpha1.VectorTargetConfig, error) {
	list := &loggingv1alpha1.VectorTargetConfigList{}
	if err := r.List(ctx, list, client.MatchingFields{common.TargetConfigTargetIndex: key}); err != nil {
		return nil, err
	}
	sort.Slice(list.Items, func(i, j int) bool {
		if !list.Items[i].CreationTimestamp.Equal(&list.Items[j].CreationTimestamp) {
			return list.Items[i].CreationTimestamp.Before(&list.Items[j].CreationTimestamp)
		}
		if list.Items[i].Namespace != list.Items[j].Namespace {
			return list.Items[i].Namespace < list.Items[j].Namespace
		}
		return list.Items[i].Name < list.Items[j].Name
	})
	return list.Items, nil
}

func newerDuplicate(configs []loggingv1alpha1.VectorTargetConfig, current *loggingv1alpha1.VectorTargetConfig) bool {
	for i := range configs {
		if configs[i].Namespace == current.Namespace && configs[i].Name == current.Name {
			return i != 0
		}
	}
	return false
}

func (r *VectorTargetConfigReconciler) pipelinesForTargetConfig(ctx context.Context, key types.NamespacedName) ([]loggingv1alpha1.VectorPipeline, error) {
	list := &loggingv1alpha1.VectorPipelineList{}
	if err := r.List(ctx, list, client.MatchingFields{common.PipelineTargetConfigIndex: targets.Key(key.Namespace, key.Name)}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *VectorTargetConfigReconciler) pipelineOutcomes(ctx context.Context, config *loggingv1alpha1.VectorTargetConfig) ([]pipelineOutcome, error) {
	pipelines, err := r.pipelinesForTargetConfig(ctx, types.NamespacedName{Namespace: config.Namespace, Name: config.Name})
	if err != nil {
		return nil, err
	}
	outcomes := make([]pipelineOutcome, 0, len(pipelines))
	for i := range pipelines {
		if pipelines[i].DeletionTimestamp.IsZero() {
			outcomes = append(outcomes, pipelineOutcome{pipeline: &pipelines[i]})
		}
	}
	return outcomes, nil
}

func (r *VectorTargetConfigReconciler) resolveTarget(ctx context.Context, config *loggingv1alpha1.VectorTargetConfig) (*appsv1.DaemonSet, bool, string, string, error) {
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	ds := &appsv1.DaemonSet{}
	key := types.NamespacedName{Namespace: config.Spec.Target.Namespace, Name: config.Spec.Target.Name}
	if err := reader.Get(ctx, key, ds); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, "DaemonSetNotFound", fmt.Sprintf("target DaemonSet %s was not found", key), nil
		}
		return nil, false, "", "", err
	}
	if !configMapMounted(ds, config.Spec.ConfigMap.Name) {
		return ds, false, "VolumeNotMounted", fmt.Sprintf("ConfigMap %q is not mounted by the target DaemonSet", config.Spec.ConfigMap.Name), nil
	}
	hasConfigDir, hasWatchConfig := vectorArgs(ds)
	if !hasConfigDir {
		return ds, false, "ConfigDirNotEnabled", "a Vector container must start with --config-dir", nil
	}
	if !hasWatchConfig {
		return ds, false, "WatchConfigDisabled", "a Vector container must start with --watch-config", nil
	}
	return ds, true, "Resolved", "target DaemonSet and hot-reload configuration resolved", nil
}

func configMapMounted(ds *appsv1.DaemonSet, configMapName string) bool {
	volumes := make(map[string]bool)
	for _, volume := range ds.Spec.Template.Spec.Volumes {
		if volume.ConfigMap != nil && volume.ConfigMap.Name == configMapName {
			volumes[volume.Name] = true
		}
		if volume.Projected != nil {
			for _, source := range volume.Projected.Sources {
				if source.ConfigMap != nil && source.ConfigMap.Name == configMapName {
					volumes[volume.Name] = true
				}
			}
		}
	}
	for _, container := range ds.Spec.Template.Spec.Containers {
		for _, mount := range container.VolumeMounts {
			if volumes[mount.Name] && path.Clean(mount.MountPath) == "/etc/vector" {
				return true
			}
		}
	}
	return false
}

func vectorArgs(ds *appsv1.DaemonSet) (bool, bool) {
	hasConfigDir := false
	for _, container := range ds.Spec.Template.Spec.Containers {
		configDir := containerArgsContain(container, "--config-dir")
		watchConfig := containerArgsContain(container, "--watch-config")
		if configDir {
			hasConfigDir = true
		}
		if configDir && watchConfig {
			return true, true
		}
	}
	return hasConfigDir, false
}

func containerArgsContain(container corev1.Container, flag string) bool {
	for _, arg := range append(append([]string(nil), container.Command...), container.Args...) {
		if arg == flag || strings.HasPrefix(arg, flag+"=") {
			return true
		}
	}
	return false
}

func (r *VectorTargetConfigReconciler) applyConfigMap(ctx context.Context, config *loggingv1alpha1.VectorTargetConfig, data map[string]string, hash string) error {
	ownerReferences := []metav1.OwnerReference{}
	if config.Namespace == config.Spec.Target.Namespace {
		ownerReferences = append(ownerReferences, *metav1.NewControllerRef(config, loggingv1alpha1.GroupVersion.WithKind("VectorTargetConfig")))
	}
	configMap := &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       config.Spec.Target.Namespace,
			Name:            config.Spec.ConfigMap.Name,
			Annotations:     map[string]string{common.ConfigHashAnnotation: hash},
			OwnerReferences: ownerReferences,
		},
		Data: data,
	}
	return r.Patch(ctx, configMap, client.Apply, client.FieldOwner(common.ConfigFieldManager), client.ForceOwnership)
}

func (r *VectorTargetConfigReconciler) verifyHotReload(ctx context.Context, ds *appsv1.DaemonSet, targetResolved bool, hash string, config *loggingv1alpha1.VectorTargetConfig) (bool, string, string, time.Duration, error) {
	if !targetResolved || ds == nil {
		condition := findCondition(config.Status.Conditions, "TargetResolved")
		reason, message := "TargetNotResolved", "hot reload cannot be verified until the target is resolved"
		if condition != nil {
			reason, message = condition.Reason, condition.Message
		}
		return false, reason, message, 30 * time.Second, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(ds.Spec.Selector)
	if err != nil {
		return false, "InvalidDaemonSetSelector", err.Error(), 30 * time.Second, err
	}
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(ds.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return false, "", "", 0, err
	}
	readyPods := 0
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp.IsZero() && pod.Annotations[common.PodConfigHashAnnotation] == hash && podIsReady(pod) {
			readyPods++
		}
	}
	desired := int(ds.Status.DesiredNumberScheduled)
	if desired > 0 && readyPods >= desired {
		return true, "Reloaded", "Vector reports the applied config hash", 0, nil
	}

	now := metav1.Now()
	timeout := r.HotReloadTimeout
	if timeout == 0 {
		timeout = time.Duration(common.DefaultReloadTimeoutSeconds) * time.Second
	}
	start := now
	if condition := findCondition(config.Status.Conditions, "Reloaded"); condition != nil &&
		(condition.Reason == "ReloadInProgress" || condition.Reason == "ReloadTimeout") {
		start = condition.LastTransitionTime
	}
	if now.Sub(start.Time) >= timeout {
		return false, "ReloadTimeout", "timed out waiting for Vector to report the new config hash", 30 * time.Second, nil
	}
	return false, "ReloadInProgress", "waiting for Vector to report the new config hash", 5 * time.Second, nil
}

func (r *VectorTargetConfigReconciler) persistPipelineOutcomes(ctx context.Context, config *loggingv1alpha1.VectorTargetConfig, outcomes []pipelineOutcome, targetResolved, applied, reloaded bool, reloadMessage string) error {
	entries := make([]loggingv1alpha1.VectorTargetConfigPipelineStatus, 0, len(outcomes))
	for i := range outcomes {
		outcome := &outcomes[i]
		conditions := []metav1.Condition{}
		acceptedStatus := metav1.ConditionFalse
		if outcome.accepted {
			acceptedStatus = metav1.ConditionTrue
		}
		setCondition(&conditions, outcome.pipeline.Generation, "Accepted", acceptedStatus, outcome.acceptedReason, outcome.message)
		appliedStatus := metav1.ConditionFalse
		appliedReason, appliedMessage := outcome.acceptedReason, outcome.message
		if outcome.applied && applied {
			appliedStatus, appliedReason, appliedMessage = metav1.ConditionTrue, "Applied", "pipeline config is in the applied ConfigMap"
		}
		setCondition(&conditions, outcome.pipeline.Generation, "Applied", appliedStatus, appliedReason, appliedMessage)
		reloadedStatus := metav1.ConditionFalse
		reloadedReason, message := outcome.reloadReason, outcome.reloadMessage
		if message == "" {
			message = reloadMessage
		}
		if outcome.accepted && outcome.applied && reloaded {
			reloadedStatus, reloadedReason, message = metav1.ConditionTrue, "Reloaded", "Vector reports the applied config hash"
		}
		if reloadedReason == "" {
			reloadedReason, message = outcome.acceptedReason, outcome.message
		}
		setCondition(&conditions, outcome.pipeline.Generation, "Reloaded", reloadedStatus, reloadedReason, message)
		ready := outcome.accepted && outcome.applied && reloaded && targetResolved
		readyStatus, readyReasonValue, readyMessageValue := metav1.ConditionFalse, "NotReady", "pipeline is not accepted, applied, and reloaded"
		if ready {
			readyStatus, readyReasonValue, readyMessageValue = metav1.ConditionTrue, "Ready", "pipeline config is active on the target"
		}
		setCondition(&conditions, outcome.pipeline.Generation, "Ready", readyStatus, readyReasonValue, readyMessageValue)
		entry := loggingv1alpha1.VectorTargetConfigPipelineStatus{
			Namespace:  outcome.pipeline.Namespace,
			Name:       outcome.pipeline.Name,
			Conditions: conditions,
		}
		entries = append(entries, entry)

		pipeline := outcome.pipeline
		pipeline.Status.ObservedGeneration = pipeline.Generation
		pipeline.Status.Conditions = conditions
		if outcome.applied && applied {
			pipeline.Status.AppliedConfigHash = outcome.hash
		} else if !outcome.accepted {
			pipeline.Status.AppliedConfigHash = ""
		}
		if err := r.updatePipelineStatus(ctx, pipeline); err != nil {
			return fmt.Errorf("update VectorPipeline status %s/%s: %w", pipeline.Namespace, pipeline.Name, err)
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Namespace != entries[j].Namespace {
			return entries[i].Namespace < entries[j].Namespace
		}
		return entries[i].Name < entries[j].Name
	})
	config.Status.Pipelines = entries
	config.Status.ObservedGeneration = config.Generation
	return nil
}

func (r *VectorTargetConfigReconciler) updatePipelineStatus(ctx context.Context, pipeline *loggingv1alpha1.VectorPipeline) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &loggingv1alpha1.VectorPipeline{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: pipeline.Namespace, Name: pipeline.Name}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		if latest.Generation != pipeline.Generation {
			return nil
		}
		previous := latest.DeepCopy()
		latest.Status = pipeline.Status
		if apiequality.Semantic.DeepEqual(previous.Status, latest.Status) {
			return nil
		}
		return r.Status().Update(ctx, latest)
	})
}

func (r *VectorTargetConfigReconciler) updateTargetConfigStatus(ctx context.Context, config *loggingv1alpha1.VectorTargetConfig) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &loggingv1alpha1.VectorTargetConfig{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: config.Namespace, Name: config.Name}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		if latest.Generation != config.Generation {
			return nil
		}
		previous := latest.DeepCopy()
		latest.Status = config.Status
		if apiequality.Semantic.DeepEqual(previous.Status, latest.Status) {
			return nil
		}
		return r.Status().Update(ctx, latest)
	})
}

func (r *VectorTargetConfigReconciler) markMissingTargetConfig(ctx context.Context, key types.NamespacedName) error {
	pipelines, err := r.pipelinesForTargetConfig(ctx, key)
	if err != nil {
		return err
	}
	for i := range pipelines {
		pipeline := &pipelines[i]
		pipeline.Status.ObservedGeneration = pipeline.Generation
		pipeline.Status.AppliedConfigHash = ""
		pipeline.Status.Conditions = nil
		setPipelineCondition(pipeline, "Accepted", metav1.ConditionFalse, "TargetConfigNotFound", fmt.Sprintf("VectorTargetConfig %s was not found", key))
		setPipelineCondition(pipeline, "Applied", metav1.ConditionFalse, "TargetConfigNotFound", "referenced VectorTargetConfig was not found")
		setPipelineCondition(pipeline, "Reloaded", metav1.ConditionFalse, "TargetConfigNotFound", "referenced VectorTargetConfig was not found")
		setPipelineCondition(pipeline, "Ready", metav1.ConditionFalse, "TargetConfigNotFound", "referenced VectorTargetConfig was not found")
		if err := r.updatePipelineStatus(ctx, pipeline); err != nil {
			return err
		}
	}
	return nil
}

func (r *VectorTargetConfigReconciler) finalizeTargetConfig(ctx context.Context, config *loggingv1alpha1.VectorTargetConfig) error {
	configMap := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: config.Spec.Target.Namespace, Name: config.Spec.ConfigMap.Name}
	if err := r.Get(ctx, key, configMap); err == nil {
		if err := r.Delete(ctx, configMap); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	outcomes, err := r.pipelineOutcomes(ctx, config)
	if err != nil {
		return err
	}
	for i := range outcomes {
		outcomes[i].pipeline.Status = loggingv1alpha1.VectorPipelineStatus{}
		if err := r.updatePipelineStatus(ctx, outcomes[i].pipeline); err != nil {
			return err
		}
	}
	controllerutil.RemoveFinalizer(config, common.TargetConfigFinalizer)
	return r.Update(ctx, config)
}

func (r *VectorTargetConfigReconciler) debouncePipelines(key string, pipelines []loggingv1alpha1.VectorPipeline) (time.Duration, bool) {
	if len(pipelines) == 0 {
		return 0, false
	}
	parts := make([]string, 0, len(pipelines))
	for i := range pipelines {
		pipeline := &pipelines[i]
		parts = append(parts, fmt.Sprintf("%s/%s:%d:%t", pipeline.Namespace, pipeline.Name, pipeline.Generation, !pipeline.DeletionTimestamp.IsZero()))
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

func (r *VectorTargetConfigReconciler) setPipelineOutcome(outcomes []pipelineOutcome, pipeline *loggingv1alpha1.VectorPipeline, accepted bool, reason, message string) {
	if outcome := findPipelineOutcome(outcomes, pipeline); outcome != nil {
		outcome.accepted = accepted
		outcome.acceptedReason = reason
		outcome.message = message
	}
}

func findPipelineOutcome(outcomes []pipelineOutcome, pipeline *loggingv1alpha1.VectorPipeline) *pipelineOutcome {
	for i := range outcomes {
		if outcomes[i].pipeline.Namespace == pipeline.Namespace && outcomes[i].pipeline.Name == pipeline.Name {
			return &outcomes[i]
		}
	}
	return nil
}

func pipelineFilename(pipeline *loggingv1alpha1.VectorPipeline) string {
	return "rca-pipeline-" + pipeline.Namespace + "-" + pipeline.Name + ".yaml"
}

func setConfigCondition(config *loggingv1alpha1.VectorTargetConfig, conditionType string, status metav1.ConditionStatus, reason, message string) {
	setCondition(&config.Status.Conditions, config.Generation, conditionType, status, reason, message)
}

func setPipelineCondition(pipeline *loggingv1alpha1.VectorPipeline, conditionType string, status metav1.ConditionStatus, reason, message string) {
	setCondition(&pipeline.Status.Conditions, pipeline.Generation, conditionType, status, reason, message)
}

func setCondition(conditions *[]metav1.Condition, generation int64, conditionType string, status metav1.ConditionStatus, reason, message string) {
	common.SetCondition(conditions, metav1.Condition{
		Type: conditionType, Status: status, Reason: reason, Message: message,
		ObservedGeneration: generation, LastTransitionTime: metav1.Now(),
	})
}

func conditionStatus(value bool) metav1.ConditionStatus {
	if value {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

func readyReason(ready bool, targetReason, reloadReason string) string {
	if ready {
		return "Ready"
	}
	if targetReason != "Resolved" {
		return targetReason
	}
	if reloadReason != "" {
		return reloadReason
	}
	return "NotReady"
}

func readyMessage(ready bool, targetMessage, reloadMessage string) string {
	if ready {
		return "target config is applied and active"
	}
	if targetMessage != "" && targetMessage != "target DaemonSet and hot-reload configuration resolved" {
		return targetMessage
	}
	return reloadMessage
}

func findCondition(conditions []metav1.Condition, conditionType string) *metav1.Condition {
	for i := range conditions {
		if conditions[i].Type == conditionType {
			return &conditions[i]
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

func (r *VectorTargetConfigReconciler) eventf(object runtime.Object, eventType, reason, messageFmt string, args ...any) {
	if r.Recorder != nil {
		r.Recorder.Eventf(object, eventType, reason, messageFmt, args...)
	}
}
