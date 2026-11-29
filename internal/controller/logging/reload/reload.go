package reload

import (
	"encoding/json"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
)

type Strategy string

const (
	Hot     Strategy = "hot"
	Rolling Strategy = "rolling"
)

func RequestedStrategy(ds *appsv1.DaemonSet) Strategy {
	if ds.Annotations["rca.example.io/reload-strategy"] == string(Rolling) {
		return Rolling
	}
	return Hot
}

func EffectiveStrategy(requested Strategy, previous, next map[string]string) Strategy {
	if requested == Rolling {
		return Rolling
	}
	if nonReloadableChange(previous, next) {
		return Rolling
	}
	return Hot
}

func nonReloadableChange(previous, next map[string]string) bool {
	if previous["base.yaml"] != next["base.yaml"] {
		return true
	}
	for name, config := range next {
		if !strings.HasPrefix(name, "pipeline-") {
			continue
		}
		var before, after map[string]any
		if previousConfig, exists := previous[name]; exists {
			if err := json.Unmarshal([]byte(previousConfig), &before); err != nil {
				return true
			}
		} else {
			before = map[string]any{}
		}
		if json.Unmarshal([]byte(config), &after) != nil {
			return true
		}
		if !equalJSON(before["sources"], after["sources"]) {
			return true
		}
		for _, key := range []string{"data_dir", "api"} {
			if !equalJSON(before[key], after[key]) {
				return true
			}
		}
	}
	return false
}

func equalJSON(left, right any) bool {
	l, _ := json.Marshal(left)
	r, _ := json.Marshal(right)
	return string(l) == string(r)
}
