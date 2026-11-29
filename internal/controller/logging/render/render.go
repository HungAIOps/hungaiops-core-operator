package render

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	"github.com/example/rca-operator/internal/common"
)

type Result struct {
	Files         map[string]string
	PipelineOrder []string
	Hash          string
}

func Render(pipelines []*loggingv1alpha1.VectorPipeline) (Result, error) {
	ordered := append([]*loggingv1alpha1.VectorPipeline(nil), pipelines...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Spec.Priority != ordered[j].Spec.Priority {
			return ordered[i].Spec.Priority < ordered[j].Spec.Priority
		}
		if ordered[i].Namespace != ordered[j].Namespace {
			return ordered[i].Namespace < ordered[j].Namespace
		}
		return ordered[i].Name < ordered[j].Name
	})

	files := map[string]string{
		"base.yaml": `{"sources":{"kubernetes_logs":{"type":"kubernetes_logs"}}}`,
	}
	order := make([]string, 0, len(ordered))
	for _, pipeline := range ordered {
		name := "pipeline-" + pipeline.Namespace + "-" + pipeline.Name + ".yaml"
		if _, exists := files[name]; exists {
			return Result{}, fmt.Errorf("duplicate rendered pipeline filename %q", name)
		}
		rendered, err := renderPipeline(pipeline)
		if err != nil {
			return Result{}, fmt.Errorf("render pipeline %s/%s: %w", pipeline.Namespace, pipeline.Name, err)
		}
		files[name] = rendered
		order = append(order, name)
	}
	return Result{Files: files, PipelineOrder: order, Hash: common.HashFiles(files)}, nil
}

func renderPipeline(pipeline *loggingv1alpha1.VectorPipeline) (string, error) {
	prefix := pipeline.Namespace + "-" + pipeline.Name + "-"
	entryName := prefix + "entry"
	transforms := make(map[string]any, len(pipeline.Spec.Transforms)+1)
	sinks := make(map[string]any, len(pipeline.Spec.Sinks))
	entryInputs := []string{"kubernetes_logs"}
	transforms[entryName] = map[string]any{
		"type":      "filter",
		"inputs":    entryInputs,
		"condition": selectorCondition(pipeline.Spec.Selector),
	}

	localNames := make(map[string]string, len(pipeline.Spec.Transforms))
	for _, component := range pipeline.Spec.Transforms {
		if component.Name == "" {
			return "", fmt.Errorf("transform name must not be empty")
		}
		if component.Name == "entry" {
			return "", fmt.Errorf("transform name %q is reserved", component.Name)
		}
		if _, exists := localNames[component.Name]; exists {
			return "", fmt.Errorf("duplicate component name %q", component.Name)
		}
		localNames[component.Name] = prefix + component.Name
	}
	for _, component := range pipeline.Spec.Transforms {
		config, err := decodeConfig(component.Config.Raw)
		if err != nil {
			return "", fmt.Errorf("transform %q config: %w", component.Name, err)
		}
		inputs, err := resolveInputs(component.Inputs, entryName, localNames)
		if err != nil {
			return "", fmt.Errorf("transform %q: %w", component.Name, err)
		}
		config["type"] = component.Type
		config["inputs"] = inputs
		transforms[prefix+component.Name] = config
	}
	for _, sink := range pipeline.Spec.Sinks {
		if sink.Name == "" {
			return "", fmt.Errorf("sink name must not be empty")
		}
		config, err := decodeConfig(sink.Config.Raw)
		if err != nil {
			return "", fmt.Errorf("sink %q config: %w", sink.Name, err)
		}
		inputs, err := resolveInputs(sink.Inputs, lastTransform(pipeline, entryName, prefix), localNames)
		if err != nil {
			return "", fmt.Errorf("sink %q: %w", sink.Name, err)
		}
		config["type"] = sink.Type
		config["inputs"] = inputs
		key := prefix + sink.Name
		if _, exists := transforms[key]; exists {
			return "", fmt.Errorf("component name %q is already used by a transform", sink.Name)
		}
		if _, exists := sinks[key]; exists {
			return "", fmt.Errorf("duplicate sink name %q", sink.Name)
		}
		sinks[key] = config
	}

	document := map[string]any{"transforms": transforms}
	if len(sinks) > 0 {
		document["sinks"] = sinks
	}
	return marshalDeterministic(document)
}

func lastTransform(pipeline *loggingv1alpha1.VectorPipeline, entry, prefix string) string {
	if len(pipeline.Spec.Transforms) == 0 {
		return entry
	}
	return prefix + pipeline.Spec.Transforms[len(pipeline.Spec.Transforms)-1].Name
}

func resolveInputs(inputs []string, defaultInput string, localNames map[string]string) ([]string, error) {
	if len(inputs) == 0 {
		return []string{defaultInput}, nil
	}
	resolved := make([]string, 0, len(inputs))
	for _, input := range inputs {
		if prefixed, ok := localNames[input]; ok {
			resolved = append(resolved, prefixed)
		} else if input == "kubernetes_logs" {
			resolved = append(resolved, input)
		} else {
			return nil, fmt.Errorf("input %q does not name a pipeline component or base source", input)
		}
	}
	return resolved, nil
}

func decodeConfig(raw []byte) (map[string]any, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{}, nil
	}
	var config map[string]any
	if err := json.Unmarshal(raw, &config); err != nil {
		return nil, err
	}
	if config == nil {
		return nil, fmt.Errorf("config must be a JSON object")
	}
	return config, nil
}

func selectorCondition(selector *loggingv1alpha1.PipelineSelector) string {
	if selector == nil {
		return "true"
	}
	conditions := make([]string, 0, len(selector.Labels)+1)
	if len(selector.Namespaces) > 0 {
		namespaces := make([]string, 0, len(selector.Namespaces))
		for _, namespace := range selector.Namespaces {
			namespaces = append(namespaces, fmt.Sprintf(`.kubernetes.pod_namespace == %q`, namespace))
		}
		conditions = append(conditions, "("+strings.Join(namespaces, " || ")+")")
	}
	labelKeys := make([]string, 0, len(selector.Labels))
	for key := range selector.Labels {
		labelKeys = append(labelKeys, key)
	}
	sort.Strings(labelKeys)
	for _, key := range labelKeys {
		conditions = append(conditions, fmt.Sprintf(`.kubernetes.pod_labels[%q] == %q`, key, selector.Labels[key]))
	}
	if len(conditions) == 0 {
		return "true"
	}
	return strings.Join(conditions, " && ")
}

func marshalDeterministic(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, data, "", "  "); err != nil {
		return "", err
	}
	return pretty.String(), nil
}
