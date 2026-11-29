package render

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	loggingv1alpha1 "github.com/example/rca-operator/api/logging/v1alpha1"
	"github.com/example/rca-operator/internal/common"
	"k8s.io/apimachinery/pkg/runtime"
)

const BaseFilename = "00-base.yaml"

type Result struct {
	Files         map[string]string
	PipelineOrder []string
	Hash          string
}

func ResolveVectorConfig(raw runtime.RawExtension) (map[string]any, error) {
	defaults := map[string]any{
		"data_dir": "/vector-data-dir",
		"api": map[string]any{
			"enabled": true,
			"address": "0.0.0.0:8686",
		},
		"sources": map[string]any{
			"kubernetes_logs": map[string]any{"type": "kubernetes_logs"},
			"host_metrics": map[string]any{
				"type": "host_metrics",
				"filesystem": map[string]any{
					"devices":     map[string]any{"excludes": []any{"binfmt_misc"}},
					"filesystems": map[string]any{"excludes": []any{"binfmt_misc"}},
					"mountpoints": map[string]any{"excludes": []any{"*/proc/sys/fs/binfmt_misc"}},
				},
			},
			"internal_metrics": map[string]any{"type": "internal_metrics"},
		},
		"sinks": map[string]any{
			"prom_exporter": map[string]any{
				"type":    "prometheus_exporter",
				"inputs":  []any{"internal_metrics"},
				"address": "0.0.0.0:9090",
			},
		},
	}
	if len(bytes.TrimSpace(raw.Raw)) == 0 && raw.Object == nil {
		return defaults, nil
	}
	data := raw.Raw
	if len(data) == 0 {
		var err error
		data, err = json.Marshal(raw.Object)
		if err != nil {
			return nil, fmt.Errorf("encode vectorConfig: %w", err)
		}
	}
	var overrides map[string]any
	if err := json.Unmarshal(data, &overrides); err != nil {
		return nil, fmt.Errorf("decode vectorConfig: %w", err)
	}
	if overrides == nil {
		return nil, fmt.Errorf("vectorConfig must be a JSON object")
	}
	for key, value := range overrides {
		defaults[key] = value
	}
	return defaults, nil
}

func Render(vectorConfig map[string]any, pipelines []*loggingv1alpha1.VectorPipeline) (Result, error) {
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

	base := make(map[string]any, len(vectorConfig))
	for key, value := range vectorConfig {
		base[key] = value
	}
	hasPipelineSink := false
	for _, pipeline := range ordered {
		if len(pipeline.Spec.Sinks) > 0 {
			hasPipelineSink = true
			break
		}
	}
	if !hasPipelineSink {
		if current, exists := base["sinks"]; !exists || current == nil {
			base["sinks"] = map[string]any{}
		}
		if sinks, ok := base["sinks"].(map[string]any); ok {
			copied := make(map[string]any, len(sinks)+1)
			for key, value := range sinks {
				copied[key] = value
			}
			if _, exists := copied["blackhole"]; !exists {
				copied["blackhole"] = map[string]any{
					"type": "blackhole", "inputs": []any{defaultSource(vectorConfig)},
				}
			}
			base["sinks"] = copied
		}
	}

	files := map[string]string{}
	baseFile, err := marshalDeterministic(base)
	if err != nil {
		return Result{}, fmt.Errorf("render base config: %w", err)
	}
	files[BaseFilename] = baseFile
	order := make([]string, 0, len(ordered))
	for _, pipeline := range ordered {
		name := "rca-pipeline-" + pipeline.Namespace + "-" + pipeline.Name + ".yaml"
		if _, exists := files[name]; exists {
			return Result{}, fmt.Errorf("duplicate rendered pipeline filename %q", name)
		}
		rendered, err := renderPipeline(pipeline, base)
		if err != nil {
			return Result{}, fmt.Errorf("render pipeline %s/%s: %w", pipeline.Namespace, pipeline.Name, err)
		}
		files[name] = rendered
		order = append(order, name)
	}
	return Result{Files: files, PipelineOrder: order, Hash: common.HashFiles(files)}, nil
}

func renderPipeline(pipeline *loggingv1alpha1.VectorPipeline, vectorConfig map[string]any) (string, error) {
	prefix := pipeline.Namespace + "-" + pipeline.Name + "-"
	entryName := prefix + "entry"
	transforms := make(map[string]any, len(pipeline.Spec.Transforms)+1)
	sinks := make(map[string]any, len(pipeline.Spec.Sinks))
	baseNames := make(map[string]struct{})
	baseSources, _ := vectorConfig["sources"].(map[string]any)
	transforms[entryName] = map[string]any{
		"type":      "filter",
		"inputs":    []string{defaultSource(vectorConfig)},
		"condition": selectorCondition(pipeline.Spec.Selector),
	}
	for _, section := range []string{"sources", "sinks"} {
		components, _ := vectorConfig[section].(map[string]any)
		for name := range components {
			baseNames[name] = struct{}{}
		}
	}
	if _, collides := baseNames["entry"]; collides {
		return "", fmt.Errorf("component name %q collides with vectorConfig", "entry")
	}
	localNames := make(map[string]string, len(pipeline.Spec.Transforms))
	for _, component := range pipeline.Spec.Transforms {
		if component.Name == "" {
			return "", fmt.Errorf("transform name must not be empty")
		}
		if component.Name == "entry" {
			return "", fmt.Errorf("transform name %q is reserved", component.Name)
		}
		if _, exists := baseNames[component.Name]; exists {
			return "", fmt.Errorf("component name %q collides with vectorConfig", component.Name)
		}
		if _, exists := localNames[component.Name]; exists {
			return "", fmt.Errorf("duplicate component name %q", component.Name)
		}
		localNames[component.Name] = prefix + component.Name
	}
	for _, sink := range pipeline.Spec.Sinks {
		if sink.Name == "" {
			return "", fmt.Errorf("sink name must not be empty")
		}
		if _, exists := baseNames[sink.Name]; exists {
			return "", fmt.Errorf("component name %q collides with vectorConfig", sink.Name)
		}
	}
	for _, component := range pipeline.Spec.Transforms {
		config, err := decodeConfig(component.Config.Raw)
		if err != nil {
			return "", fmt.Errorf("transform %q config: %w", component.Name, err)
		}
		inputs, err := resolveInputs(component.Inputs, entryName, localNames, baseSources)
		if err != nil {
			return "", fmt.Errorf("transform %q: %w", component.Name, err)
		}
		config["type"] = component.Type
		config["inputs"] = inputs
		transforms[prefix+component.Name] = config
	}
	for _, sink := range pipeline.Spec.Sinks {
		config, err := decodeConfig(sink.Config.Raw)
		if err != nil {
			return "", fmt.Errorf("sink %q config: %w", sink.Name, err)
		}
		inputs, err := resolveInputs(sink.Inputs, lastTransform(pipeline, entryName, prefix), localNames, baseSources)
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

func defaultSource(vectorConfig map[string]any) string {
	const fallback = "kubernetes_logs"
	sources, _ := vectorConfig["sources"].(map[string]any)
	if _, exists := sources[fallback]; exists {
		return fallback
	}
	names := make([]string, 0, len(sources))
	for name := range sources {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) > 0 {
		return names[0]
	}
	return fallback
}

func lastTransform(pipeline *loggingv1alpha1.VectorPipeline, entry, prefix string) string {
	if len(pipeline.Spec.Transforms) == 0 {
		return entry
	}
	return prefix + pipeline.Spec.Transforms[len(pipeline.Spec.Transforms)-1].Name
}

func resolveInputs(inputs []string, defaultInput string, localNames map[string]string, baseSources map[string]any) ([]string, error) {
	if len(inputs) == 0 {
		return []string{defaultInput}, nil
	}
	resolved := make([]string, 0, len(inputs))
	for _, input := range inputs {
		if prefixed, ok := localNames[input]; ok {
			resolved = append(resolved, prefixed)
		} else if _, ok := baseSources[input]; ok {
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
