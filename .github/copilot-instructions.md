# Copilot Instructions

## Workspace Overview
This repository is a Go/Kubebuilder v4 Kubernetes operator for a modular root-cause analysis framework. It is deployed as one manager binary and one Deployment with independent controllers. The first component is Vector configuration synchronization through the `logging.hungaiops.io/v1alpha1` API.

Keep controller components independent. Controllers must not import or call each other; use their CRDs and status to communicate. Put genuinely shared behavior in `internal/common/`.

The module path and API domain currently use placeholders (`github.com/example/rca-operator` and `example.io`). Keep these values consistent, and do not replace them with environment-specific values unless asked.

## Repository Layout
- `api/logging/v1alpha1/` for the VectorPipeline API types and generated deep-copy code
- `cmd/main.go` for manager setup, controller selection, cache configuration, and leader election
- `internal/controller/logging/` for the DaemonSet reconciler and pipeline event mapping
- `internal/controller/logging/{render,validate,reload,targets}/` for focused logging-controller functionality
- `internal/common/` for shared conditions, hashing, annotation keys, and constants
- `config/crd/`, `config/rbac/`, `config/default/`, and `config/samples/` for generated Kubernetes resources and examples
- `hack/boilerplate.go.txt` for generated-file headers

Add a future component as its own API group and `internal/controller/<component>/` package. Do not put component-specific behavior in `internal/common/`.

## API and Controller Rules
- Follow the existing Kubebuilder multigroup layout and API markers. Regenerate deep-copy code with `make generate`; regenerate CRDs and RBAC with `make manifests`. Do not hand-edit generated files.
- Phase 1 supports explicit `VectorPipeline.spec.targets` only. `targetSelector` and its XOR CEL validation are deferred; do not introduce selector-only pipelines until target selection is implemented end to end.
- Preserve the target map-list keys (`namespace`, `name`) in both spec and status. Keep per-target conditions and status isolated so a failure on one target does not overwrite another target's state.
- Reconcile one managed DaemonSet per request. Keep the DaemonSet cache label-filtered and use the `spec.targetKeys` field index for pipeline lookup. Pipeline updates must enqueue both removed and current targets.
- Use the existing finalizer, condition, event, retry, and status-update patterns. Make reconcile idempotent and avoid status writes when values have not changed.
- Keep server-side apply field managers and the DaemonSet owner reference for generated ConfigMaps. Do not edit the user-managed DaemonSet spec except for the `checksum/config` pod-template annotation during rolling reloads.
- Preserve the 5-second debounce, requeue/backoff behavior, and per-DaemonSet annotations defined in `README.md`. Do not broaden cross-namespace access beyond `allowed-namespaces`.

## Vector Configuration Rules
- Keep rendering deterministic: sort pipelines by priority, namespace, and name; emit `base.yaml` and `pipeline-<namespace>-<name>.yaml`; prefix every pipeline component name with `<namespace>-<name>-`.
- Keep validation before ConfigMap application. A pipeline-specific validation failure should exclude only that pipeline; a global or combined failure must retain the last good ConfigMap.
- Treat VRL as executable code inside the log agent. Preserve the namespace allow-list boundary and avoid weakening validation or selector handling.
- `hot` reload depends on the configured reloader/API integration reporting `rca.example.io/config-hash`. Rolling reloads must patch only `checksum/config`; let the DaemonSet controller honor `maxUnavailable` and `minReadySeconds`.
- Update the sample manifests and README when changing API fields, annotations, config format, or reload behavior. GitOps users should ignore the managed `checksum/config` annotation.

## Go Rules
- Target Go 1.22 or later and retain type safety. Prefer existing Kubernetes/controller-runtime helpers over custom abstractions.
- Return errors to the reconciler for transient or unexpected failures; do not silently swallow errors or return success-shaped fallbacks.
- Use structured `logr` logging, Kubernetes Events, and the existing Prometheus metrics for apply, validation, reload, and failure paths.
- Keep comments short and explain non-obvious intent. Avoid environment-specific paths and unnecessary dependencies.
- Do not edit generated `zz_generated.deepcopy.go` or generated CRD/RBAC files directly.

## Testing and Validation Rules
- Add focused tests for new behavior in the existing package test files. Keep rendering, allow-list, reload, and validation tests close to their implementations.
- Use Ginkgo/envtest for Kubernetes reconciliation behavior; the envtest flow should cover target removal and missing DaemonSets.
- Run `make test` for generated manifests, unit tests, and envtest. Also run `make lint` and `make vet` for Go changes.
- Run `make docker-build` when changing the Dockerfile or runtime image. The operator image must include the Vector CLI used by `vector validate`.
- Run `make validate-chart` for any changes under `deploy/chart/`.
- Do not claim a check passed if it was skipped or could not run; state the limitation plainly.

## LLM Token Usage Rules
- Keep investigations and generated changes scoped to the requested feature. Prefer concise, evidence-based summaries.

## What To Avoid
- Do not create controller-to-controller dependencies or put logging-specific logic in shared packages.
- Do not bypass the field index, managed-DaemonSet label filter, namespace allow-list, validation gate, or per-target status model.
- Do not remove finalizer cleanup, debounce, status-subresource behavior, or server-side apply semantics without an explicit design change.
- Do not add a webhook or `targetSelector` support as part of phase 1; both are future work.
