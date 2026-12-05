package logminer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	api "github.com/example/rca-operator/api/logminer/v1alpha1"
)

func digest(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func value[T any](v *T, def T) T {
	if v == nil {
		return def
	}
	return *v
}
func nonempty(s, def string) string {
	if s == "" {
		return def
	}
	return s
}
func name(base, suffix string) string {
	if len(base)+len(suffix)+1 <= 63 {
		return base + "-" + suffix
	}
	return base[:48] + "-" + digest(base)[:6] + "-" + suffix
}
func config(m *api.LogMiner) map[string]any {
	c := m.Spec.Config
	k := m.Spec.Kafka
	drain := func(d api.DrainConfig, defaults bool) map[string]any {
		v := map[string]any{}
		if defaults || d.SimTh != nil {
			v["sim_th"] = value(d.SimTh, 0.4)
		}
		if defaults || d.Depth != nil {
			v["depth"] = value(d.Depth, int32(4))
		}
		if defaults || d.MaxChildren != nil {
			v["max_children"] = value(d.MaxChildren, int32(100))
		}
		if defaults || d.MaxClusters != nil {
			v["max_clusters"] = value(d.MaxClusters, int32(1000))
		}
		return v
	}
	overrides := map[string]any{}
	for k, v := range c.ServiceOverrides {
		overrides[k] = drain(v, false)
	}
	levels := c.MineLevels
	if levels == nil {
		levels = []string{"UNKNOWN", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL", "FATAL"}
	}
	return map[string]any{"kafka_brokers": k.Brokers, "raw_topic": nonempty(k.RawTopic, "raw-logs"), "miss_topic": nonempty(k.MissTopic, "log-misses"), "worker_group": nonempty(k.WorkerGroup, "log-miner-workers"), "learner_group": nonempty(k.LearnerGroup, "log-miner-learners"), "bucket_seconds": value(c.BucketSeconds, int32(60)), "ttl_seconds": value(c.TTLSeconds, int32(691200)), "batch_size": value(c.BatchSize, int32(500)), "batch_seconds": value(c.BatchSeconds, float64(1)), "mine_levels": levels, "state_sync_interval_seconds": value(c.StateSyncIntervalSeconds, float64(5)), "full_search_strategy": nonempty(c.FullSearchStrategy, "fallback"), "snapshot_interval_seconds": value(c.SnapshotIntervalSeconds, int32(60)), "drain": drain(c.Drain, true), "service_overrides": overrides, "template_retire_after_seconds": value(c.TemplateRetireAfterSeconds, int32(604800)), "retire_sweep_interval_seconds": value(c.RetireSweepIntervalSeconds, int32(3600)), "metrics_port": value(&m.Spec.Metrics.Port, int32(8000))}
}
