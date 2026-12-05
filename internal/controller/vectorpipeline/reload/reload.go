package reload

import (
	"encoding/json"

	"github.com/example/rca-operator/internal/controller/vectorpipeline/render"
)

func RestartRequired(previous, next map[string]string) bool {
	oldBase, oldFound := previous[render.BaseFilename]
	newBase, newFound := next[render.BaseFilename]
	if !newFound {
		return true
	}
	if !oldFound {
		return false
	}
	var before, after map[string]any
	if json.Unmarshal([]byte(oldBase), &before) != nil || json.Unmarshal([]byte(newBase), &after) != nil {
		return true
	}
	for _, key := range []string{"data_dir", "api", "sources"} {
		oldValue, _ := json.Marshal(before[key])
		newValue, _ := json.Marshal(after[key])
		if string(oldValue) != string(newValue) {
			return true
		}
	}
	return false
}
