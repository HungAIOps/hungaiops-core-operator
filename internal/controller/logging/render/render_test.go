package render

import (
	"encoding/json"
	"strings"
	"testing"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestRenderIsDeterministicAndPrefixesComponents(t *testing.T) {
	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "app-logs"},
		Spec: loggingv1alpha1.VectorPipelineSpec{
			Targets: []loggingv1alpha1.VectorTarget{{Namespace: "agents", Name: "one"}},
			Transforms: []loggingv1alpha1.VectorComponent{
				{Name: "parse", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{"source":". = parse_json!(.message)"}`)}},
				{Name: "drop-debug", Type: "filter", Inputs: []string{"parse"}, Config: runtime.RawExtension{Raw: []byte(`{"condition":".level != \"debug\""}`)}},
			},
			Sinks: []loggingv1alpha1.VectorSink{
				{Name: "out", Type: "console", Inputs: []string{"drop-debug"}, Config: runtime.RawExtension{Raw: []byte(`{"encoding":{"codec":"json"}}`)}},
			},
		},
	}

	first, err := Render([]*loggingv1alpha1.VectorPipeline{pipeline})
	if err != nil {
		t.Fatal(err)
	}
	second, err := Render([]*loggingv1alpha1.VectorPipeline{pipeline})
	if err != nil {
		t.Fatal(err)
	}
	if first.Hash != second.Hash {
		t.Fatalf("render hash changed across identical renders: %s != %s", first.Hash, second.Hash)
	}
	if !strings.Contains(first.Files["pipeline-team-a-app-logs.yaml"], `"team-a-app-logs-parse"`) {
		t.Fatal("transform component was not pipeline-prefixed")
	}
	if !strings.Contains(first.Files["pipeline-team-a-app-logs.yaml"], `"team-a-app-logs-drop-debug"`) ||
		!strings.Contains(first.Files["pipeline-team-a-app-logs.yaml"], `"team-a-app-logs-out"`) {
		t.Fatal("input or sink component was not pipeline-prefixed")
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(first.Files["pipeline-team-a-app-logs.yaml"]), &decoded); err != nil {
		t.Fatalf("rendered JSON/YAML is invalid: %v", err)
	}
}

func TestRenderWiresDefaultAndExplicitInputs(t *testing.T) {
	pipeline := &loggingv1alpha1.VectorPipeline{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "app"},
		Spec: loggingv1alpha1.VectorPipelineSpec{
			Transforms: []loggingv1alpha1.VectorComponent{
				{Name: "parse", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{"source":". = {}"}`)}},
				{Name: "keep", Type: "filter", Inputs: []string{"parse"}, Config: runtime.RawExtension{Raw: []byte(`{"condition":"true"}`)}},
			},
			Sinks: []loggingv1alpha1.VectorSink{
				{Name: "out", Type: "console", Config: runtime.RawExtension{Raw: []byte(`{"encoding":{"codec":"json"}}`)}},
			},
		},
	}

	result, err := Render([]*loggingv1alpha1.VectorPipeline{pipeline})
	if err != nil {
		t.Fatal(err)
	}
	var document struct {
		Transforms map[string]struct {
			Inputs []string `json:"inputs"`
		} `json:"transforms"`
		Sinks map[string]struct {
			Inputs []string `json:"inputs"`
		} `json:"sinks"`
	}
	if err := json.Unmarshal([]byte(result.Files["pipeline-team-app.yaml"]), &document); err != nil {
		t.Fatal(err)
	}
	assertInputs := func(component string, got []string, want string) {
		t.Helper()
		if len(got) != 1 || got[0] != want {
			t.Errorf("%s inputs = %v, want [%s]", component, got, want)
		}
	}
	assertInputs("entry", document.Transforms["team-app-entry"].Inputs, "kubernetes_logs")
	assertInputs("first transform", document.Transforms["team-app-parse"].Inputs, "team-app-entry")
	assertInputs("explicit transform input", document.Transforms["team-app-keep"].Inputs, "team-app-parse")
	assertInputs("default sink input", document.Sinks["team-app-out"].Inputs, "team-app-keep")
}

func TestRenderPrefixesSameComponentNamesAcrossPipelines(t *testing.T) {
	makePipeline := func(namespace, name string) *loggingv1alpha1.VectorPipeline {
		return &loggingv1alpha1.VectorPipeline{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
			Spec: loggingv1alpha1.VectorPipelineSpec{Transforms: []loggingv1alpha1.VectorComponent{
				{Name: "parse", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{"source":". = {}"}`)}},
			}},
		}
	}
	result, err := Render([]*loggingv1alpha1.VectorPipeline{
		makePipeline("team-a", "one"),
		makePipeline("team-b", "two"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(result.Files["pipeline-team-a-one.yaml"], `"team-a-one-parse"`) ||
		!strings.Contains(result.Files["pipeline-team-b-two.yaml"], `"team-b-two-parse"`) {
		t.Fatal("same-named components were not uniquely prefixed")
	}
}

func TestRenderRejectsInvalidComponentGraphs(t *testing.T) {
	tests := []struct {
		name       string
		transforms []loggingv1alpha1.VectorComponent
		sinks      []loggingv1alpha1.VectorSink
	}{
		{
			name: "duplicate transform",
			transforms: []loggingv1alpha1.VectorComponent{
				{Name: "parse", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{}`)}},
				{Name: "parse", Type: "filter", Config: runtime.RawExtension{Raw: []byte(`{}`)}},
			},
		},
		{
			name: "reserved entry transform",
			transforms: []loggingv1alpha1.VectorComponent{
				{Name: "entry", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{}`)}},
			},
		},
		{
			name: "unknown input",
			transforms: []loggingv1alpha1.VectorComponent{
				{Name: "parse", Type: "remap", Inputs: []string{"missing"}, Config: runtime.RawExtension{Raw: []byte(`{}`)}},
			},
		},
		{
			name: "malformed config",
			transforms: []loggingv1alpha1.VectorComponent{
				{Name: "parse", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{`)}},
			},
		},
		{
			name: "non-object config",
			transforms: []loggingv1alpha1.VectorComponent{
				{Name: "parse", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`null`)}},
			},
		},
		{
			name: "sink collides with transform",
			transforms: []loggingv1alpha1.VectorComponent{
				{Name: "shared", Type: "remap", Config: runtime.RawExtension{Raw: []byte(`{}`)}},
			},
			sinks: []loggingv1alpha1.VectorSink{
				{Name: "shared", Type: "console", Inputs: []string{"shared"}, Config: runtime.RawExtension{Raw: []byte(`{}`)}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pipeline := &loggingv1alpha1.VectorPipeline{
				ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: "app"},
				Spec:       loggingv1alpha1.VectorPipelineSpec{Transforms: tt.transforms, Sinks: tt.sinks},
			}
			if _, err := Render([]*loggingv1alpha1.VectorPipeline{pipeline}); err == nil {
				t.Fatal("Render() succeeded; want an error")
			}
		})
	}
}

func TestRenderSortsByPriorityThenNamespaceAndName(t *testing.T) {
	makePipeline := func(namespace, name string, priority int32) *loggingv1alpha1.VectorPipeline {
		return &loggingv1alpha1.VectorPipeline{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
			Spec:       loggingv1alpha1.VectorPipelineSpec{Priority: priority},
		}
	}
	result, err := Render([]*loggingv1alpha1.VectorPipeline{
		makePipeline("z", "later", 20),
		makePipeline("b", "second", 10),
		makePipeline("a", "first", 10),
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"pipeline-a-first.yaml", "pipeline-b-second.yaml", "pipeline-z-later.yaml"}
	if len(result.PipelineOrder) != len(want) {
		t.Fatalf("got pipeline order %v, want %v", result.PipelineOrder, want)
	}
	for i := range want {
		if result.PipelineOrder[i] != want[i] {
			t.Errorf("pipeline order[%d] = %q, want %q", i, result.PipelineOrder[i], want[i])
		}
		if _, ok := result.Files[want[i]]; !ok {
			t.Errorf("missing rendered file %q", want[i])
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
