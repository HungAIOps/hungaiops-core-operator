package validate

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/example/rca-operator/internal/controller/vectorpipeline/render"
)

type Runner interface {
	Validate(context.Context, map[string]string) error
}

type VectorRunner struct {
	Binary string
}

func (r VectorRunner) Validate(ctx context.Context, files map[string]string) error {
	binary := r.Binary
	if binary == "" {
		binary = "vector"
	}
	dir, err := os.MkdirTemp("", "rca-vector-validate-*")
	if err != nil {
		return fmt.Errorf("create validation directory: %w", err)
	}
	defer os.RemoveAll(dir)
	for name, content := range files {
		if filepath.Base(name) != name || strings.Contains(name, "..") {
			return fmt.Errorf("invalid config filename %q", name)
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0600); err != nil {
			return fmt.Errorf("write config %q: %w", name, err)
		}
	}
	cmd := exec.CommandContext(ctx, binary, "validate", "--no-environment", "--config-dir", dir)
	output, err := cmd.CombinedOutput()
	if err != nil {
		message := strings.TrimSpace(string(output))
		if message == "" {
			return fmt.Errorf("vector validate: %w", err)
		}
		return fmt.Errorf("vector validate: %w: %s", err, message)
	}
	return nil
}

// Isolate validates each pipeline with the base config. Invalid pipelines are
// returned by filename; a final combined validation catches cross-pipeline issues.
func Isolate(ctx context.Context, runner Runner, files map[string]string) (map[string]error, error) {
	if err := runner.Validate(ctx, files); err == nil {
		return map[string]error{}, nil
	}
	base, ok := files[render.BaseFilename]
	if !ok {
		return nil, fmt.Errorf("rendered config has no %s", render.BaseFilename)
	}
	excluded := make(map[string]error)
	validFiles := map[string]string{render.BaseFilename: base}
	for name, content := range files {
		if name == render.BaseFilename {
			continue
		}
		if err := runner.Validate(ctx, map[string]string{render.BaseFilename: base, name: content}); err != nil {
			excluded[name] = err
			continue
		}
		validFiles[name] = content
	}
	if err := runner.Validate(ctx, validFiles); err != nil {
		return excluded, fmt.Errorf("combined rendered config is invalid after per-pipeline isolation: %w", err)
	}
	return excluded, nil
}
