package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	logminerv1alpha1 "github.com/example/rca-operator/api/logminer/v1alpha1"
	logminercontroller "github.com/example/rca-operator/internal/controller/logminer"
	vectorpipelinecontroller "github.com/example/rca-operator/internal/controller/vectorpipeline"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func main() {
	var enabledControllers string
	flag.StringVar(&enabledControllers, "enable-controllers", "all", "Comma-separated controller groups to enable, or all.")
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseDevMode(false)))

	scheme := runtime.NewScheme()
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(appsv1.AddToScheme(scheme))
	utilruntime.Must(loggingv1alpha1.AddToScheme(scheme))
	utilruntime.Must(logminerv1alpha1.AddToScheme(scheme))

	enabled, err := parseControllers(enabledControllers)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	manager, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: ":8080"},
		HealthProbeBindAddress: ":8081",
		LeaderElection:         true,
		LeaderElectionID:       "rca-operator.example.io",
	})
	if err != nil {
		ctrl.Log.Error(err, "unable to create manager")
		os.Exit(1)
	}
	if enabled["logging"] {
		reconciler := &vectorpipelinecontroller.VectorTargetConfigReconciler{
			Client:    manager.GetClient(),
			APIReader: manager.GetAPIReader(),
			Scheme:    manager.GetScheme(),
			Recorder:  manager.GetEventRecorderFor("rca-operator-logging"),
		}
		if err := reconciler.SetupWithManager(manager); err != nil {
			ctrl.Log.Error(err, "unable to create logging controller")
			os.Exit(1)
		}
	}
	if enabled["logminer"] {
		if err := (&logminercontroller.Reconciler{Client: manager.GetClient(), Scheme: manager.GetScheme()}).SetupWithManager(manager); err != nil {
			ctrl.Log.Error(err, "unable to create logminer controller")
			os.Exit(1)
		}
	}
	if err := manager.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := manager.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up ready check")
		os.Exit(1)
	}
	if err := manager.Start(ctrl.SetupSignalHandler()); err != nil {
		ctrl.Log.Error(err, "problem running manager")
		os.Exit(1)
	}
}

func parseControllers(value string) (map[string]bool, error) {
	enabled := make(map[string]bool)
	all := false
	names := make([]string, 0)
	for _, name := range strings.Split(value, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if name == "all" {
			all = true
			continue
		}
		if name != "logging" && name != "logminer" {
			return nil, fmt.Errorf("unknown controller group %q", name)
		}
		names = append(names, name)
		enabled[name] = true
	}
	if all && len(names) > 0 {
		return nil, fmt.Errorf("\"all\" cannot be combined with named controllers")
	}
	if all {
		return map[string]bool{"logging": true, "logminer": true}, nil
	}
	return enabled, nil
}
