package render

import (
	"encoding/json"
	"strings"
	"testing"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestResolveVectorConfigDefaultsAndTopLevelMerge(t *testing.T) {
	defaults, err := ResolveVectorConfig(runtime.RawExtension{})
	if err != nil {
		t.Fatal(err)
	}
	if defaults["data_dir"] != "/vector-data-dir" {
		t.Fatalf("default data_dir = %v", defaults["data_dir"])
	}
	if _, ok := defaults["api"]; !ok {
		t.Fatal("default api config is missing")
	}
	defaultSources := defaults["sources"].(map[string]any)
	if _, ok := defaultSources["host_metrics"]; !ok {
		t.Fatal("default host_metrics source is missing")
	}

	merged, err := ResolveVectorConfig(runtime.RawExtension{Raw: []byte(`{"data_dir":"/custom","sources":{"custom":{"type":"demo"}}}`)})
	if err != nil {
		t.Fatal(err)
	}
	if merged["data_dir"] != "/custom" {
		t.Fatalf("merged data_dir = %v", merged["data_dir"])
	}
	if _, ok := merged["api"]; !ok {
		t.Fatal("unspecified top-level api default was replaced")
	}
	sources := merged["sources"].(map[string]any)
	if len(sources) != 1 || sources["custom"] == nil {
		t.Fatalf("sources override did not replace the entire default key: %#v", sources)
	}
}

func TestRenderIsDeterministicAndPrefixesComponents(t *testing.T) {
	config, err := ResolveVectorConfig(runtime.RawExtension{})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "app-logs"},
		Spec: loggingv1alpha1.VectorPipelineSpec{
			Transforms: []loggingv1alpha1.VectorComponent{
				{Name: "parse", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{"source":". = parse_json!(.message)"}`)}},
				{Name: "drop-debug", Type: "filter", Inputs: []string{"parse"}, Config: runtime.RawExtension{Raw: []byte(`{"condition":".level != \"debug\""}`)}},
			},
			Sinks: []loggingv1alpha1.VectorSink{
				{Name: "out", Type: "console", Inputs: []string{"drop-debug"}, Config: runtime.RawExtension{Raw: []byte(`{"encoding":{"codec":"json"}}`)}},
			},
		},
	}

	first, err := Render(config, []*loggingv1alpha1.VectorPipeline{pipeline})
	if err != nil {
		t.Fatal(err)
	}
	second, err := Render(config, []*loggingv1alpha1.VectorPipeline{pipeline})
	if err != nil {
		t.Fatal(err)
	}
	if first.Hash != second.Hash {
		t.Fatalf("render hash changed across identical renders: %s != %s", first.Hash, second.Hash)
	}
	filename := "rca-pipeline-team-a-app-logs.yaml"
	if !strings.Contains(first.Files[filename], `"team-a-app-logs-parse"`) ||
		!strings.Contains(first.Files[filename], `"team-a-app-logs-drop-debug"`) ||
		!strings.Contains(first.Files[filename], `"team-a-app-logs-out"`) {
		t.Fatal("pipeline components were not prefixed")
	}
	if _, ok := first.Files[BaseFilename]; !ok {
		t.Fatalf("missing base config %q", BaseFilename)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(first.Files[filename]), &decoded); err != nil {
		t.Fatalf("rendered JSON/YAML is invalid: %v", err)
	}
}

func TestRenderAddsBlackholeWhenNoPipelineDefinesSink(t *testing.T) {
	config, err := ResolveVectorConfig(runtime.RawExtension{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := Render(config, nil)
	if err != nil {
		t.Fatal(err)
	}
	var base map[string]any
	if err := json.Unmarshal([]byte(result.Files[BaseFilename]), &base); err != nil {
		t.Fatal(err)
	}
	sinks := base["sinks"].(map[string]any)
	blackhole, ok := sinks["blackhole"].(map[string]any)
	if !ok || blackhole["type"] != "blackhole" {
		t.Fatalf("blackhole sink = %#v", sinks["blackhole"])
	}
}

func TestRenderUsesOverriddenBaseSource(t *testing.T) {
	config, err := ResolveVectorConfig(runtime.RawExtension{Raw: []byte(`{"sources":{"custom":{"type":"demo"}},"sinks":{}}`)})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "app"},
		Spec: loggingv1alpha1.VectorPipelineSpec{Transforms: []loggingv1alpha1.VectorComponent{
			{Name: "parse", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{}`)}},
		}},
	}
	result, err := Render(config, []*loggingv1alpha1.VectorPipeline{pipeline})
	if err != nil {
		t.Fatal(err)
	}
	var pipelineFile map[string]map[string]map[string]any
	if err := json.Unmarshal([]byte(result.Files["rca-pipeline-team-app.yaml"]), &pipelineFile); err != nil {
		t.Fatal(err)
	}
	entry := pipelineFile["transforms"]["team-app-entry"]
	if got := entry["inputs"].([]any)[0]; got != "custom" {
		t.Fatalf("entry input = %v, want custom", got)
	}
	var base map[string]any
	if err := json.Unmarshal([]byte(result.Files[BaseFilename]), &base); err != nil {
		t.Fatal(err)
	}
	blackhole := base["sinks"].(map[string]any)["blackhole"].(map[string]any)
	if got := blackhole["inputs"].([]any)[0]; got != "custom" {
		t.Fatalf("blackhole input = %v, want custom", got)
	}
}

func TestRenderRejectsPipelineNameCollidingWithVectorConfig(t *testing.T) {
	config, err := ResolveVectorConfig(runtime.RawExtension{})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "app"},
		Spec: loggingv1alpha1.VectorPipelineSpec{
			Transforms: []loggingv1alpha1.VectorComponent{
				{Name: "host_metrics", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{}`)}},
			},
		},
	}
	if _, err := Render(config, []*loggingv1alpha1.VectorPipeline{pipeline}); err == nil || !strings.Contains(err.Error(), "collides with vectorConfig") {
		t.Fatalf("Render() error = %v, want vectorConfig collision", err)
	}
}

func TestRenderSortsByPriorityThenNamespaceAndName(t *testing.T) {
	config, err := ResolveVectorConfig(runtime.RawExtension{})
	if err != nil {
		t.Fatal(err)
	}
	makePipeline := func(namespace, name string, priority int32) *loggingv1alpha1.VectorPipeline {
		return &loggingv1alpha1.VectorPipeline{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
			Spec:       loggingv1alpha1.VectorPipelineSpec{Priority: priority},
		}
	}
	result, err := Render(config, []*loggingv1alpha1.VectorPipeline{
		makePipeline("z", "later", 20),
		makePipeline("b", "second", 10),
		makePipeline("a", "first", 10),
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"rca-pipeline-a-first.yaml", "rca-pipeline-b-second.yaml", "rca-pipeline-z-later.yaml"}
	if len(result.PipelineOrder) != len(want) {
		t.Fatalf("got pipeline order %v, want %v", result.PipelineOrder, want)
	}
	for i := range want {
		if result.PipelineOrder[i] != want[i] {
			t.Errorf("pipeline order[%d] = %q, want %q", i, result.PipelineOrder[i], want[i])
		}
	}
}

func TestSelectorNamespacesAreAlternativeMatches(t *testing.T) {
	condition := selectorCondition(&loggingv1alpha1.PipelineSelector{
		Namespaces: []string{"team-a", "team-b"},
		Labels:     map[string]string{"app": "api"},
	})
	if !strings.Contains(condition, " || ") || !strings.Contains(condition, " && ") {
		t.Fatalf("expected namespace alternatives combined with label matches, got %q", condition)
	}
}
