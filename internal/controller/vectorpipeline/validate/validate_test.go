package validate

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/example/rca-operator/internal/controller/vectorpipeline/render"
)

type fakeRunner struct {
	calls int
	fail  func(map[string]string) bool
}

func (r *fakeRunner) Validate(_ context.Context, files map[string]string) error {
	r.calls++
	if r.fail != nil && r.fail(files) {
		return errors.New("invalid Vector component")
	}
	return nil
}

func TestIsolateExcludesOnlyInvalidPipeline(t *testing.T) {
	runner := &fakeRunner{fail: func(files map[string]string) bool {
		for _, content := range files {
			if strings.Contains(content, `"type":"invalid"`) {
				return true
			}
		}
		return false
	}}
	files := map[string]string{
		render.BaseFilename:             `{"sources":{"kubernetes_logs":{"type":"kubernetes_logs"}}}`,
		"rca-pipeline-team-good.yaml":   `{"transforms":{"good":{"type":"remap"}}}`,
		"rca-pipeline-team-broken.yaml": `{"transforms":{"bad":{"type":"invalid"}}}`,
	}
	excluded, err := Isolate(context.Background(), runner, files)
	if err != nil {
		t.Fatal(err)
	}
	if len(excluded) != 1 {
		t.Fatalf("excluded %d pipelines, want 1", len(excluded))
	}
	if _, ok := excluded["rca-pipeline-team-broken.yaml"]; !ok {
		t.Fatal("invalid pipeline was not isolated")
	}
	if runner.calls != 4 {
		t.Fatalf("validator called %d times, want full + two isolated + final combined", runner.calls)
	}
}

func TestIsolateReturnsImmediatelyWhenFullConfigIsValid(t *testing.T) {
	runner := &fakeRunner{}
	excluded, err := Isolate(context.Background(), runner, map[string]string{
		render.BaseFilename:           `{"sources":{}}`,
		"rca-pipeline-team-good.yaml": `{"transforms":{}}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(excluded) != 0 || runner.calls != 1 {
		t.Fatalf("excluded=%v calls=%d, want no exclusions and one validation", excluded, runner.calls)
	}
}

func TestIsolateReportsCrossPipelineValidationFailure(t *testing.T) {
	runner := &fakeRunner{fail: func(files map[string]string) bool {
		return files["rca-pipeline-team-a.yaml"] != "" && files["rca-pipeline-team-b.yaml"] != ""
	}}
	excluded, err := Isolate(context.Background(), runner, map[string]string{
		render.BaseFilename:        `{"sources":{}}`,
		"rca-pipeline-team-a.yaml": `{"transforms":{}}`,
		"rca-pipeline-team-b.yaml": `{"transforms":{}}`,
	})
	if err == nil {
		t.Fatal("Isolate() succeeded; want combined validation error")
	}
	if len(excluded) != 0 {
		t.Fatalf("excluded pipelines %v, want none (failure is cross-pipeline)", excluded)
	}
}

func TestIsolateRequiresBaseConfigAfterValidationFailure(t *testing.T) {
	runner := &fakeRunner{fail: func(map[string]string) bool { return true }}
	if _, err := Isolate(context.Background(), runner, map[string]string{"rca-pipeline-team-app.yaml": `{}`}); err == nil {
		t.Fatal("Isolate() succeeded without base config")
	}
}
