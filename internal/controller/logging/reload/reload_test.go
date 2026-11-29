package reload

import "testing"

func TestRestartRequiredForNonReloadableBaseChanges(t *testing.T) {
	tests := []struct {
		name string
		old  string
		next string
	}{
		{name: "data directory", old: `{"data_dir":"/old"}`, next: `{"data_dir":"/new"}`},
		{name: "api", old: `{"api":{"enabled":false}}`, next: `{"api":{"enabled":true}}`},
		{name: "sources", old: `{"sources":{"old":{"type":"demo"}}}`, next: `{"sources":{"new":{"type":"demo"}}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous := map[string]string{"00-base.yaml": tt.old}
			next := map[string]string{"00-base.yaml": tt.next}
			if !RestartRequired(previous, next) {
				t.Fatal("RestartRequired() = false, want true")
			}
		})
	}
}

func TestPipelineChangesDoNotRequireRestart(t *testing.T) {
	previous := map[string]string{
		"00-base.yaml": `{"data_dir":"/data","api":{"enabled":true},"sources":{"logs":{"type":"demo"}}}`,
	}
	next := map[string]string{
		"00-base.yaml":               previous["00-base.yaml"],
		"rca-pipeline-team-app.yaml": `{"transforms":{"team-app-parse":{"type":"remap"}}}`,
	}
	if RestartRequired(previous, next) {
		t.Fatal("pipeline-only change requires restart")
	}
}
