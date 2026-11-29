package reload

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
)

func TestNewPipelineDoesNotForceRolling(t *testing.T) {
	before := map[string]string{"base.yaml": `{"sources":{"kubernetes_logs":{"type":"kubernetes_logs"}}}`}
	after := map[string]string{
		"base.yaml":              before["base.yaml"],
		"pipeline-team-app.yaml": `{"transforms":{"team-app-parse":{"type":"remap"}}}`,
	}
	if got := EffectiveStrategy(Hot, before, after); got != Hot {
		t.Fatalf("new transform pipeline selected %q, want hot reload", got)
	}
}

func TestBaseConfigChangeForcesRolling(t *testing.T) {
	before := map[string]string{"base.yaml": `{"sources":{"old":{"type":"kubernetes_logs"}}}`}
	after := map[string]string{"base.yaml": `{"sources":{"new":{"type":"kubernetes_logs"}}}`}
	if got := EffectiveStrategy(Hot, before, after); got != Rolling {
		t.Fatalf("base config change selected %q, want rolling reload", got)
	}
}

func TestEffectiveStrategyFallsBackForNonReloadableSettings(t *testing.T) {
	tests := []struct {
		name string
		old  string
		next string
	}{
		{
			name: "source change",
			old:  `{"sources":{"one":{"type":"kubernetes_logs"}}}`,
			next: `{"sources":{"two":{"type":"kubernetes_logs"}}}`,
		},
		{
			name: "data directory change",
			old:  `{"data_dir":"/var/lib/vector"}`,
			next: `{"data_dir":"/data/vector"}`,
		},
		{
			name: "api settings change",
			old:  `{"api":{"enabled":false}}`,
			next: `{"api":{"enabled":true}}`,
		},
		{
			name: "invalid previous config",
			old:  `{`,
			next: `{"transforms":{}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldFiles := map[string]string{"pipeline-team-app.yaml": tt.old}
			newFiles := map[string]string{"pipeline-team-app.yaml": tt.next}
			if got := EffectiveStrategy(Hot, oldFiles, newFiles); got != Rolling {
				t.Fatalf("EffectiveStrategy() = %q, want rolling", got)
			}
		})
	}
}

func TestRequestedStrategyDefaultsToHot(t *testing.T) {
	ds := &appsv1.DaemonSet{}
	if got := RequestedStrategy(ds); got != Hot {
		t.Fatalf("RequestedStrategy() = %q, want hot", got)
	}
	ds.Annotations = map[string]string{"rca.example.io/reload-strategy": "rolling"}
	if got := RequestedStrategy(ds); got != Rolling {
		t.Fatalf("RequestedStrategy() = %q, want rolling", got)
	}
}

func TestExplicitRollingStrategyOverridesDiff(t *testing.T) {
	if got := EffectiveStrategy(Rolling, nil, nil); got != Rolling {
		t.Fatalf("EffectiveStrategy() = %q, want rolling", got)
	}
}
