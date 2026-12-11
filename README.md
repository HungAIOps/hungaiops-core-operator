# RCA Operator

RCA Operator is a modular-monolith Kubernetes operator: one manager process runs
independent controllers, with communication between components reserved for
their APIs and status. The initial `logging.hungaiops.io/v1alpha1` API renders
`VectorPipeline` resources into configuration for Vector DaemonSets managed by
`VectorTargetConfig`.

The Go module path still uses the `github.com/example/rca-operator` placeholder.

## Logging controller

The logging controller reconciles one namespaced `VectorTargetConfig` at a
time. It creates the named ConfigMap in the target DaemonSet's namespace even
before that DaemonSet exists. The ConfigMap is mounted by the Vector chart at
`/etc/vector`; the DaemonSet must also start Vector with `--config-dir` and
`--watch-config`. The operator never modifies a DaemonSet or its pod template.

Install the operator first, then create the `VectorTargetConfig`, and only then
install or upgrade the Vector chart. The target config and pipeline may live in
an administrative namespace while the DaemonSet and ConfigMap live elsewhere.
By default, only pipelines in the target config's namespace are allowed.
Set `spec.allowedNamespaces` to explicitly allow additional pipeline
namespaces.

Configure the Vector chart to mount the ConfigMap named in
`VectorTargetConfig.spec.configMap.name`, for example:

```yaml
existingConfigMaps:
  - vector-agent-a-config
```

`VectorTargetConfig.spec.vectorConfig` is optional. Its defaults provide
`data_dir`, the Vector API, Kubernetes logs, host and internal metrics, and a
Prometheus exporter. A user-supplied top-level key (`data_dir`, `api`,
`sources`, or `sinks`) replaces that entire default key; it does not deep-merge
with the default value. The default Prometheus exporter provides a sink when no
pipeline defines one. If you override `sinks`, ensure the resulting configuration
has at least one sink.

Each DaemonSet may have only one `VectorTargetConfig`; a later duplicate is
reported with `TargetResolved=False, reason=DuplicateTarget`. Pipelines refer
to one config using `spec.targetConfigRef`; its namespace defaults to the
pipeline namespace. Pipelines may define transforms and sinks, but not global
Vector settings. Component names that collide with a source or sink in the
resolved base config are rejected.

The controller sorts pipelines by ascending priority, namespace, and name.
It writes `00-base.yaml` plus one
`rca-pipeline-<namespace>-<name>.yaml` per accepted pipeline. Component names
are prefixed with `<pipeline-namespace>-<pipeline-name>-`. The log selector
(`spec.selector`) filters applicable records independently of target
authorization.

Vector validates the merged config before application. A pipeline-specific
validation failure excludes only that pipeline; a base or combined validation
failure retains the last good ConfigMap. ConfigMaps use server-side apply with
field manager `rca-operator`. Same-namespace ConfigMaps have an owner reference
to their `VectorTargetConfig`; for cross-namespace targets, the config's
finalizer explicitly deletes the ConfigMap because Kubernetes does not permit
cross-namespace owner references.

Reload is hot-only and relies on the configured Vector reloader/API integration
reporting `rca.example.io/config-hash`. If `data_dir`, `api`, or `sources`
change, the controller sets `RestartRequired=True`; it still does not patch
the DaemonSet. `TargetResolved` reports when the ConfigMap is not mounted or
the Vector container does not enable config-dir watching. Target config and
pipeline statuses expose acceptance, application, reload, and readiness
conditions; one invalid pipeline does not hide the status of the others.

Enable the logging controller with `--enable-controllers=logging`; `all` is the
default. Leader election is enabled. `make generate`, `make manifests`,
`make test`, `make lint`, `make vet`, `make docker-build`, and `make deploy`
provide the standard project workflow.

## Development

The controller invokes `vector validate --no-environment --config-dir` before
applying configuration. The runtime image therefore includes the pinned Vector
CLI as well as the manager. Unit tests cover default config merging,
deterministic rendering, allow-listing, duplicate targets, reload requirements,
and per-pipeline validation isolation.

## LogMiner (alpha)

The `logminer` controller manages a worker and learner Deployment and metrics
Service from a namespaced `LogMiner` resource. See
`config/samples/logminer_v1alpha1_logminer.yaml` and the design in
`docs/plan/log-miner-crd-plan.md`. Kafka topics and Redis data are external and
are not deleted with the resource. Use distinct Kafka topics/groups and isolated
Redis storage for independent installations.

Set exactly one of `spec.redis.url` and `spec.redis.urlSecretKeyRef`. For Redis
without authentication, set `url` to an endpoint such as
`redis://redis:6379/0`. Both `redis://` and `rediss://` are accepted.

For password authentication with a separate endpoint and password, reference a
Secret key in the LogMiner namespace.

```yaml
redis:
  url: rediss://redis:6379/0
  passwordSecretRef:
    name: log-miner-redis
    key: password
```

The operator assembles the connection URL in a LogMiner-owned Secret for both
roles. Rotating the password rolls both Deployments while preserving the Redis
destination. The generated Secret is retained until the LogMiner is deleted.
To supply a complete URL from an existing Secret, use
`urlSecretKeyRef: {name: log-miner-redis, key: url}` as the only Redis field.
Keep the miss topic partition count fixed while processing; messages may be
processed more than once after retries or rebalances.

The two roles share mining configuration and image. Replica counts, Deployment
strategy and pod template can be set per role. Changes to topic/group identity,
Drain settings, masking or Redis destination require a planned migration and
are blocked. Metrics are exposed through role-specific Services on port 8000
by default. Deployment readiness does not establish Kafka/Redis connectivity;
the application currently has no health endpoint. Helm does not automatically
upgrade CRDs from its `crds/` directory: apply updated CRDs before upgrading
the chart.
