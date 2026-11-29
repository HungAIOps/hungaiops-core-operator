# RCA Operator

RCA Operator is a modular-monolith Kubernetes operator: one manager process runs
independent controllers, with communication between components reserved for
their APIs and status. The initial `logging.example.io/v1alpha1` API synchronizes
`VectorPipeline` resources into configuration for selected Vector DaemonSets.

The module and API domain currently use the reserved `example` placeholders.
Replace `github.com/example/rca-operator` and `example.io` consistently before
publishing or deploying this project.

## Logging controller

The logging controller reconciles one DaemonSet at a time. It watches only
DaemonSets labeled `rca.example.io/vector-managed: "true"`; it does not create
or otherwise change the DaemonSet's pod spec, containers, or volumes. A
`VectorPipeline` names one or more `{namespace, name}` targets. Cross-namespace
targets are accepted only when the target DaemonSet's
`rca.example.io/allowed-namespaces` annotation lists the pipeline namespace.
Without that annotation, only pipelines in the DaemonSet's own namespace are
allowed.
VRL executes inside the privileged log agent; restrict pipeline write access
and cross-namespace allow-lists to trusted teams.

Per-DaemonSet annotations:

| Annotation | Values | Default |
| --- | --- | --- |
| `rca.example.io/reload-strategy` | `hot` or `rolling` | `hot` |
| `rca.example.io/config-dir` | Vector config directory | `/etc/vector` |
| `rca.example.io/allowed-namespaces` | Comma-separated namespaces | DaemonSet namespace only |

The user-managed DaemonSet mounts `<daemonset-name>-rca-config` as a whole
directory (not with `subPath`) at the configured directory and starts Vector
with `--config-dir <directory> --watch-config`. The operator writes `base.yaml`
and one `pipeline-<namespace>-<name>.yaml` per valid pipeline. Component names
are prefixed with `<pipeline-namespace>-<pipeline-name>-` to avoid collisions.
Pipelines merge by ascending priority, then namespace and name.

Vector validates the combined config before application. If a single pipeline
fails validation, that pipeline is excluded while valid pipelines remain
eligible for application. A global or cross-pipeline validation failure retains
the last known-good ConfigMap. ConfigMaps use server-side apply and an owner
reference to their DaemonSet.

`hot` reload relies on the Vector reloader/API integration updating pod
annotation `rca.example.io/config-hash` to the active hash. Config changes to
base/source or global Vector settings automatically use a rolling update
instead. Rolling updates patch only the pod-template annotation
`checksum/config`, so the DaemonSet's configured update strategy,
`maxUnavailable`, and `minReadySeconds` remain authoritative. Configure
Helm/ArgoCD to ignore the `checksum/config` pod-template annotation in diffs,
otherwise GitOps may continuously revert operator-triggered rollouts.

Phase 1 supports explicit `spec.targets` only. Label-based DaemonSet
`targetSelector` and its mutually-exclusive CEL rule are deferred to phase 2.
Log applicability selection is separate: `spec.selector` can filter by log
labels and Kubernetes namespaces.

Enable the logging controller with `--enable-controllers=logging`; `all` is the
default. Leader election is enabled. `make generate`, `make manifests`,
`make test`, `make docker-build`, and `make deploy` provide the standard project
workflow.

## Development

The controller invokes `vector validate --no-environment --config-dir` before
applying configuration. The runtime image therefore includes the pinned Vector
CLI as well as the manager. Unit tests cover deterministic rendering, component
prefixing, target allow-lists, and single-pipeline validation isolation.
