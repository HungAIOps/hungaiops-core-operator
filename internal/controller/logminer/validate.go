package logminer

import (
	"fmt"
	api "github.com/example/rca-operator/api/logminer/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"strings"
)

func validate(m *api.LogMiner, c map[string]any) error {
	if m.Spec.Image == "" || m.Spec.Kafka.Brokers == "" || m.Spec.Redis.URLSecretKeyRef.Name == "" || m.Spec.Redis.URLSecretKeyRef.Key == "" {
		return fmt.Errorf("image, brokers, and Redis Secret name and key are required")
	}
	if c["raw_topic"] == c["miss_topic"] || c["worker_group"] == c["learner_group"] {
		return fmt.Errorf("topics and consumer groups must be distinct")
	}
	if value(m.Spec.Config.BatchSeconds, 1) <= 0 || value(m.Spec.Config.StateSyncIntervalSeconds, 5) <= 0 {
		return fmt.Errorf("intervals must be positive")
	}
	for _, role := range []api.RoleConfig{m.Spec.Worker, m.Spec.Learner} {
		if value(role.Replicas, int32(1)) < 0 {
			return fmt.Errorf("replicas cannot be negative")
		}
		if p := role.Deployment.PodTemplate; p != nil {
			if err := validateTemplate(p); err != nil {
				return err
			}
		}
	}
	return nil
}
func validateTemplate(p *corev1.PodTemplateSpec) error {
	for k := range p.Labels {
		if strings.HasPrefix(k, prefix) || strings.HasPrefix(k, "app.kubernetes.io/") {
			return fmt.Errorf("reserved label %s", k)
		}
	}
	for k := range p.Annotations {
		if strings.HasPrefix(k, prefix) {
			return fmt.Errorf("reserved annotation %s", k)
		}
	}
	seen := map[string]bool{}
	for _, c := range p.Spec.Containers {
		if c.Name == "" || seen[c.Name] {
			return fmt.Errorf("container names must be unique")
		}
		seen[c.Name] = true
		if c.Name == "log-miner" {
			if c.Image != "" || len(c.Command) > 0 || len(c.Args) > 0 || c.ImagePullPolicy != "" || len(c.Ports) > 0 {
				return fmt.Errorf("application image, command, args, pull policy and ports are operator-managed")
			}
			for _, e := range c.Env {
				if strings.HasPrefix(e.Name, "LOGMINER_") {
					return fmt.Errorf("reserved environment variable %s", e.Name)
				}
			}
			if len(c.EnvFrom) > 0 {
				return fmt.Errorf("envFrom is not supported for the application container")
			}
			for _, v := range c.VolumeMounts {
				if v.Name == "logminer-config" || v.MountPath == "/etc/log-miner" || strings.HasPrefix(v.MountPath, "/etc/log-miner/") {
					return fmt.Errorf("reserved config mount")
				}
			}
		}
	}
	for _, v := range p.Spec.Volumes {
		if v.Name == "logminer-config" {
			return fmt.Errorf("reserved volume name")
		}
	}
	return nil
}
