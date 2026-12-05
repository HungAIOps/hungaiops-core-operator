# Log-miner CRD and operator implementation plan

- **Status:** Draft
- **Scope:** `hungaiops-core-operator` and the log-miner application in `hungaiops-anomaly-detection/projects/log/log-miner`
- **Goal:** Define an API and reconciliation contract for deploying, scaling, configuring, and upgrading the log-miner's learner and worker as one application.

## Current application and constraints

The worker consumes the raw Kafka topic, matches messages against a local read-only copy of Drain state, updates Redis for matches, and forwards misses to Kafka keyed by service. The learner consumes misses, is the single state writer for each service, persists Drain snapshots and registry records in Redis, publishes state versions, and runs retirement sweeps. Kafka consumer groups distribute partitions across replicas. Both roles must use compatible masking and Drain configuration.

- The miss topic's partition count must remain fixed during processing: changing it can remap service keys and break single-writer ownership. Learner replicas above the miss partition count do not increase active parallelism; similarly worker parallelism is bounded by raw topic partitions.
- Redis keys have a fixed `logminer:` prefix. Independent installations must use isolated Redis databases/instances and independent Kafka topics and groups unless deliberately acting as one installation. The operator cannot infer safe sharing from addresses alone.
- Processing is at least once, and retries or rebalances can double-count. A rollout cannot promise exactly-once processing or lossless behavior under arbitrary failures.
- The existing program supports YAML passed with `--config`, `LOGMINER_` environment overrides, and `--role`. Its only HTTP server exposes Prometheus metrics. There is no application health/readiness endpoint, Kafka authentication/TLS configuration, or configurable Redis key prefix. Redis URL authentication and `rediss://` are passed to the Redis client; validate actual deployment compatibility before relying on them.
- Termination attempts to flush and commit, but Redis retries can block indefinitely and Kafka producer flush can take 30 seconds. A grace period reduces forced termination risk but cannot guarantee a successful drain.

## API proposal

Add a separate namespaced API group following this operator's multigroup convention: `logminer.hungaiops.io/v1alpha1`, kind `LogMiner`, plural `logminers`, short name `lm`. This group name is a proposed API decision, not an existing API. One resource owns the two roles and their common runtime configuration. Kafka, Redis, topics, and credentials remain externally managed; no cluster-scoped or cross-namespace references in the initial release.

The following is a proposed CR, not an implemented schema. Fields shown in the example and described below define the intended v1alpha1 surface; omit optional fields to use the stated defaults. Images are required and should use immutable digests in production.

```yaml
apiVersion: logminer.hungaiops.io/v1alpha1
kind: LogMiner
metadata:
  name: production
  namespace: observability
spec:
  image: registry.example.com/log-miner@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  imagePullPolicy: IfNotPresent
  imagePullSecrets: []
  kafka:
    brokers: kafka.observability.svc:9092
    rawTopic: raw-logs
    missTopic: log-misses
    workerGroup: log-miner-workers
    learnerGroup: log-miner-learners
  redis:
    urlSecretKeyRef:
      name: log-miner-redis
      key: url
  config:
    bucketSeconds: 60
    ttlSeconds: 691200
    batchSize: 500
    batchSeconds: 1
    mineLevels: [UNKNOWN, INFO, WARN, WARNING, ERROR, CRITICAL, FATAL]
    stateSyncIntervalSeconds: 5
    fullSearchStrategy: fallback
    snapshotIntervalSeconds: 60
    drain:
      simTh: 0.4
      depth: 4
      maxChildren: 100
      maxClusters: 1000
    serviceOverrides:
      payment-service:
        simTh: 0.6
        maxClusters: 2000
    templateRetireAfterSeconds: 604800
    retireSweepIntervalSeconds: 3600
    # Optional ConfigMap key containing a YAML list of Drain3 masking rules.
    # maskingConfigMapKeyRef: {name: log-miner-masks, key: masks.yaml}
  metrics:
    port: 8000
  worker:
    replicas: 2
    deployment:
      strategy:
        type: RollingUpdate
        rollingUpdate: {maxUnavailable: 0, maxSurge: 1}
      progressDeadlineSeconds: 600
      podTemplate:
        metadata:
          annotations: {example.com/team: observability}
        spec:
          terminationGracePeriodSeconds: 120
          containers:
            - name: log-miner
              resources:
                requests: {cpu: 100m, memory: 256Mi}
                limits: {memory: 1Gi}
  learner:
    replicas: 1
    deployment:
      podTemplate:
        spec:
          containers:
            - name: log-miner
              resources:
                requests: {cpu: 100m, memory: 256Mi}
                limits: {memory: 1Gi}
```

Create the referenced Redis Secret separately, for example with key `url` containing a full `redis://` or `rediss://` URL. Do not put credentials in the CR, ConfigMap, status, Events, or logs.

### Field contract and validation

| Field | Contract |
| --- | --- |
| `image` | Required nonempty shared image reference. Both roles use the same image/version to reduce compatibility drift. |
| `imagePullPolicy`, `imagePullSecrets` | Kubernetes pull policy (`Always`, `IfNotPresent`, `Never`; default `IfNotPresent`) and same-namespace pull secret names; default empty. |
| `kafka.brokers` | Required nonempty bootstrap server string as accepted by the app, e.g. comma-separated `host:port` entries. No default to localhost. |
| `kafka.rawTopic`, `missTopic` | Defaults `raw-logs`, `log-misses`; nonempty and distinct. Topics are pre-created and not modified by the operator. |
| `kafka.workerGroup`, `learnerGroup` | Defaults `log-miner-workers`, `log-miner-learners`; nonempty and distinct. Changing them changes Kafka offset ownership and may replay records because the application uses `earliest`. |
| `redis.urlSecretKeyRef` | Required local Secret name and key, nonempty. Inject as `LOGMINER_REDIS_URL` using `secretKeyRef`. The controller checks reference existence/key without exposing its value. |
| `config.bucketSeconds` | Only `60` is supported; default 60. |
| `config.ttlSeconds`, `batchSize`, `snapshotIntervalSeconds`, `templateRetireAfterSeconds`, `retireSweepIntervalSeconds` | Integers >= 1; defaults respectively 691200, 500, 60, 604800, 3600. |
| `config.batchSeconds`, `stateSyncIntervalSeconds` | Numbers > 0; defaults 1 and 5. Preserve fractional values. |
| `config.mineLevels` | Set of unique nonempty strings; default `[UNKNOWN, INFO, WARN, WARNING, ERROR, CRITICAL, FATAL]`. Keep application semantics; don't silently normalize entries. |
| `config.fullSearchStrategy` | `never`, `fallback`, or `always`; default `fallback`. |
| `config.drain` | Typed object: `simTh` 0..1 default 0.4; `depth` >= 3 default 4; `maxChildren` >= 1 default 100; `maxClusters` >= 1 default 1000. |
| `config.serviceOverrides` | Map keyed by nonempty service name to a partial Drain object with the same field constraints. Omitted override fields inherit the global Drain values; reject unknown properties. |
| `config.maskingConfigMapKeyRef` | Optional same-namespace ConfigMap name/key containing YAML list of `{regex_pattern, mask_with}`; absent uses app defaults. Validate structure and regex compatibility before rollout, without logging contents. |
| `metrics.port` | Integer 1..65535; default 8000. Create one ClusterIP Service per role with a named `metrics` port; `/metrics` is the only supported endpoint. |
| `worker.replicas`, `learner.replicas` | Integers >= 0, default 1. Zero intentionally pauses that role; reflect this in status and document backlog implications. |
| `worker.deployment`, `learner.deployment` | Optional role-specific Deployment configuration, with `strategy`, `progressDeadlineSeconds`, and `podTemplate` as described below. Defaults apply independently. |
| `deployment.strategy` | Kubernetes `DeploymentStrategy`; default `RollingUpdate` with `maxUnavailable: 0`, `maxSurge: 1`. Allow `Recreate` and valid rolling-update values; reject invalid combinations. Strategy affects availability and rebalance behavior. |
| `deployment.progressDeadlineSeconds` | Integer >= 1; default 600. Apply to the role's Deployment. |
| `deployment.podTemplate` | Optional typed Kubernetes `PodTemplateSpec` customization. `spec.terminationGracePeriodSeconds` defaults to 120; it is a limit, not a flush guarantee. See the merge contract below. |

Use pointer fields where omission must differ from explicit zero, especially replica counts. Apply defaults in CRD schema and ensure the renderer uses identical defaults for old objects. Enforce scalar bounds, enum, required references, and distinct topics/groups via structural OpenAPI/CEL where supported. Validate config file content and referenced object existence during reconciliation; invalid input must not replace the last known good workloads. Restrict ConfigMap and Secret references to the CR namespace. Set size limits for maps and masking input before rendering. Validate the permitted pod-template fields and reject reserved-field conflicts; do not permit per-role overrides of shared application configuration.

### Default Deployment values

The following defaults apply independently to both roles when a field is omitted. The learner and worker use the same defaults initially, but users can override each role's supported settings separately. `spec.image`, Kafka brokers, and the Redis Secret reference remain required; resources have no default requests or limits.

| Setting | Worker default | Learner default |
| --- | --- | --- |
| Deployment name | `<name>-worker` | `<name>-learner` |
| Replicas | 1 | 1 |
| Strategy | `RollingUpdate` | `RollingUpdate` |
| Rolling update | `maxUnavailable: 0`, `maxSurge: 1` | `maxUnavailable: 0`, `maxSurge: 1` |
| Progress deadline | 600 seconds | 600 seconds |
| Termination grace period | 120 seconds | 120 seconds |
| Application container | `log-miner` | `log-miner` |
| Image and pull policy | Shared `spec.image`; `IfNotPresent` unless specified | Shared `spec.image`; `IfNotPresent` unless specified |
| Command | `log-miner --config /etc/log-miner/config.yaml --role worker` | `log-miner --config /etc/log-miner/config.yaml --role learner` |
| Shared configuration and Redis | Same generated config and referenced Redis Secret | Same generated config and referenced Redis Secret |
| Metrics | Port 8000 unless `spec.metrics.port` is set; role-specific Service | Port 8000 unless `spec.metrics.port` is set; role-specific Service |
| Readiness, liveness and startup probes | None | None |
| Resources, scheduling, security context and extra containers/volumes | No operator-specified values | No operator-specified values |

Defaults apply only to omitted fields. If a user selects `Recreate`, do not populate `rollingUpdate`; for `RollingUpdate`, fill omitted rolling-update parameters individually. Explicitly provided valid values, including zero where Kubernetes permits it, are preserved. Kubernetes may apply its own defaults to omitted Pod fields; the renderer must account for API-server defaulting to avoid reconciliation loops. User-specified probes may affect Deployment availability, but the default lack of probes means availability does not prove processing health. Scaling a role to zero is an intentional pause, as described in the status contract.

### Deployment and pod-template merge contract

Each role has its own `deployment` configuration because rollout behavior and Pod requirements can differ. `deployment.strategy` and `progressDeadlineSeconds` map to Deployment fields; `deployment.podTemplate` customizes its Pod template. Use Kubernetes API types (`apps/v1.DeploymentStrategy` and `core/v1.PodTemplateSpec`) and a structural CRD schema, with explicit validation of the supported subset. Unknown or unsupported fields must be rejected rather than silently pruned or ignored. Do not expose the entire Deployment spec: the operator owns replicas, selectors and resource identity.

Build an operator default template, validate user input, then apply a deterministic strategic merge using Kubernetes patch semantics against that default; named `containers`, `env`, `volumes`, and `volumeMounts` merge by their Kubernetes merge keys, while other lists follow Kubernetes patch metadata and may be replaced. Explicitly test the semantics for every supported list. A container named `log-miner` customizes the generated application container; other container names add sidecars, and `initContainers` may be added. An omitted field preserves the default. Document how explicit empty lists and nulls behave, and reject attempted deletion of required entries. Reconciliation must produce the same result on repeated application and restore operator-owned fields after drift.

Supported customization includes pod labels and annotations, resources, readiness/liveness/startup probes, scheduling (`nodeSelector`, affinity, tolerations, topology spread constraints), pod and container security contexts, service account, image pull secrets, extra volumes and mounts, non-reserved environment variables, sidecars and init containers. Validate Kubernetes types and reserved names, mount paths, and ports. Custom probes are supplied by the user and must exist in the image or reach a real endpoint; LogMiner currently has no readiness or liveness endpoint. Do not create a default probe that claims Kafka or Redis health. Additional Secret or ConfigMap references in the pod template follow Kubernetes semantics; document that they are not watched for rollout unless explicitly implemented.

The operator owns and protects the application container name, image and pull policy, command/args and role, `LOGMINER_*` environment variables, generated config and masking volumes/mount paths, metrics port, selector labels, and checksum annotations. Reject a conflicting input with an actionable `ConfigValid=False` condition; do not silently overwrite user intent. Sidecars and user-provided mounts must not shadow reserved volume names or paths. Restrict application containers to one `log-miner` entry and reject invalid or duplicate names. Protect selector labels in both Deployment and Pod metadata. Pod templates are powerful and may allow arbitrary code and access to namespace resources through sidecars, volumes or service accounts; Kubernetes RBAC, admission policies and namespace trust govern who may create or edit CRs. Do not log environment or Secret contents.

Keep `spec.image`, `imagePullPolicy`, `imagePullSecrets`, shared mining configuration, and role `replicas` as the canonical top-level values. For pull secrets, merge the top-level and template lists by name with duplicates removed; do not use a second source for the application image. Any overlap not explicitly supported is rejected, avoiding ambiguous precedence. Template changes trigger the Deployment's normal rollout; invalid templates retain the last known good resources.

### Rendered resources and configuration

For resource `<name>`, create `<name>-worker` and `<name>-learner` Deployments and metrics Services, plus a managed `<name>-config` ConfigMap. Apply deterministic names, role labels, owner references, and non-overlapping immutable Deployment selectors incorporating the CR identity. Detect name collisions with objects not owned by this CR and report a conflict; never adopt or overwrite them. Respect Kubernetes name length rules using a deterministic shortened name/hash if needed.

Render the shared non-secret config as `config.yaml` in application snake_case (`kafka_brokers`, `raw_topic`, `miss_topic`, `worker_group`, `learner_group`, `bucket_seconds`, `ttl_seconds`, `batch_size`, `batch_seconds`, `mine_levels`, `state_sync_interval_seconds`, `full_search_strategy`, `snapshot_interval_seconds`, `drain.sim_th`, `drain.depth`, `drain.max_children`, `drain.max_clusters`, `service_overrides`, `template_retire_after_seconds`, `retire_sweep_interval_seconds`, `metrics_port`). Set `masking_file` to a stable mounted path only when a mask reference exists. Mount the same config and mask contents read-only in both roles; run `log-miner --config /etc/log-miner/config.yaml --role worker|learner`. Set the Redis Secret environment variable in both containers. Render Service ports from `metrics.port`.

Use stable hashes of rendered configuration and referenced mask content on both pod templates to trigger a rollout. Watch referenced ConfigMaps and Secrets and map changes to all referring CRs. For Secret rotation, trigger rollout using Secret change events and an opaque version marker; never publish a hash of secret contents. Missing references or invalid config set status and retain existing workloads; never delete healthy resources as a response to a transient invalid edit. Limit RBAC to required namespaced resources and avoid printing Secret data.

Kubernetes readiness may initially mean only that the container is running: the metrics server starts before Kafka and Redis connectivity is proven. Do not present a TCP/metrics probe or Deployment availability as end-to-end processing health. Add real application readiness/liveness and dependency semantics in a separate app change before providing default health-based probes; dependency outages should not automatically create liveness restart loops.

## Reconciliation, status, and lifecycle

1. Watch `LogMiner`, owned Deployments/Services/ConfigMaps, and referenced Secrets/ConfigMaps. Reconcile idempotently and requeue transient API errors with backoff. Use status subresource and avoid no-op status writes.
2. Validate spec and references before changing resources. Render both roles from one configuration snapshot. Use owner references for garbage collection; deletion removes managed Kubernetes resources but never Kafka topics, consumer offsets, Redis keys, or external Secrets/ConfigMaps. No finalizer is needed for these external resources.
3. Apply managed resources with a dedicated field manager, respecting resource ownership. Surface apply conflicts and invalid input through conditions and Events. For mutable external dependencies, document that the operator cannot verify topic partition stability or data isolation without extra integrations.
4. Track desired and observed Deployment generations and replica counts. Compute `observedGeneration` only after evaluating the current spec. Suggested status:

```yaml
status:
  observedGeneration: 3
  appliedConfigHash: "sha256:..."
  worker:
    deploymentName: production-worker
    desiredReplicas: 2
    readyReplicas: 2
    updatedReplicas: 2
    availableReplicas: 2
  learner:
    deploymentName: production-learner
    desiredReplicas: 1
    readyReplicas: 1
    updatedReplicas: 1
    availableReplicas: 1
  conditions:
    - type: Ready
      status: "True"
      reason: WorkloadsAvailable
      message: Both Deployments have converged to their requested replica counts
      observedGeneration: 3
      lastTransitionTime: "2026-12-05T00:00:00Z"
```

Use standard `metav1.Condition` map-list keyed by type: `ConfigValid`, `DependenciesResolved`, `Progressing`, `Ready`, and `Degraded`. Define reasons including `InvalidConfig`, `ReferenceNotFound`, `OwnershipConflict`, `RolloutInProgress`, `ProgressDeadlineExceeded`, and `WorkloadsAvailable`. `Ready=True` only when config and references are valid, each Deployment observed its desired generation and all desired replicas are updated and available, and neither role is intentionally scaled to zero; a paused role yields `Ready=False` with `RolePaused`. This is Kubernetes workload readiness, not proof of Kafka/Redis connectivity, processing correctness, or matching lag. No message or status field contains secret values.

## Upgrade and operations policy

- Image, configuration, or pod-template updates initiate the configured Deployment strategy. By default use `maxUnavailable: 0` and `maxSurge: 1` for positive replica counts; user-selected `Recreate` or other rollout settings can reduce availability.  Kafka group rebalance governs ownership, and scaling or rollouts may cause reprocessing. Maintain one shared configuration for both roles, but rolling updates necessarily allow old and new pods to coexist temporarily.
- Only automatically roll out changes documented as backward-compatible between old and new processes and their persisted Drain state. An image rollback is an explicit spec edit; Kubernetes readiness does not prove data/schema compatibility. Keep previous images available and verify rollback compatibility before upgrading.
- Masking, Drain parameters, service overrides, Redis endpoint, topics, groups, and partition mapping are potentially state- or ownership-breaking. Block edits to these fields after initial creation by default with a clear status reason, including changes to referenced mask content; permit safe credential-only Secret rotations when the effective Redis destination remains the same only if that can be established without leaking credentials. Otherwise conservatively require a planned migration. This policy requires comparing a persisted non-secret applied configuration snapshot and a non-sensitive destination identity, not just desired vs current pod spec. Secret destination changes cannot safely be determined from resourceVersion alone.
- Provide a documented manual migration: stop upstream ingestion, scale workers to zero and drain in-flight misses, then scale learners to zero; confirm all consumers have exited and record offsets/state; back up Redis; perform the explicitly planned state/topic/group migration; update configuration while stopped; start learners first, then workers, and resume ingestion. Validate externally that miss backlog is drained, no old consumers remain, and the new topology is safe. Support such changes only through a future explicit migration mechanism; simply setting replicas to zero does not bypass the guard. Document restoration and rollback before execution. No automatic deletion of Redis state or Kafka offsets.
- Mutable image tags and externally changed topics, Secrets, or Redis data can bypass assumptions; recommend immutable images and controlled dependency administration. Kubernetes Deployment convergence is not a sufficient compatibility gate; coordinated mixed-version protocol and state compatibility must be defined and tested in the application before production upgrades.

## Implementation phases

1. Agree API group, naming, installation isolation, and the disruptive-change/migration policy. Confirm the application image entrypoint and state compatibility matrix; no claim of safe arbitrary upgrade until tested.
2. Add `api/logminer/v1alpha1` types, defaults, validations, conditions and status subresource; register group/scheme and controller in `cmd/main.go` and `PROJECT`. Generate deep-copy, CRD and RBAC with the existing Makefile; add namespaced permissions and referenced-object watches. Keep this controller independent of logging controllers.
3. Implement deterministic rendering, the pod-template merge contract and ownership checks, local-reference validation, config and Secret rotation handling, status, and events in `internal/controller/logminer/`. Implement the conservative change guard and document its persistence/restart semantics before enabling updates.
4. Add sample CR, Secret example without real credentials, deployment documentation, generated CRDs and chart packaging. Follow existing chart conventions, including explicit CRD upgrade instructions because Helm does not automatically upgrade CRDs in `crds/`.
5. Add focused renderer/validation unit tests and envtest reconciliation tests. Run `make test`, `make lint`, `make vet`, and `make validate-chart` when corresponding implementation/chart changes land. Run an integration scenario with real Kafka/Redis and the published app image covering both roles, scaling, restart/rebalance, masking changes, Secret rotation, failure recovery, and compatible upgrade/rollback. Confirm records and offsets, not only pod availability.

## Acceptance criteria

- [ ] A valid CR creates two independently scalable Deployments, matching metrics Services, and one shared config; application settings match the CR and both roles receive identical mining configuration.
- [ ] Role-specific Deployment strategy and pod-template settings merge deterministically, including probes and sidecars, while reserved-field conflicts are rejected and reported.
- [ ] Invalid configuration, missing references, and ownership conflicts produce actionable conditions without overwriting the last working workloads or revealing credentials.
- [ ] External config/Secret updates trigger appropriate rollout or a blocked-change condition, including after operator restart; deletion preserves external data and dependencies.
- [ ] Status accurately reports observed generation, role replicas, rollout failures, and intentional pause without claiming processing health.
- [ ] Compatibility-sensitive edits are blocked until a supported explicit migration procedure exists; fixed miss-topic partitioning, at-least-once delivery, and isolation requirements are documented.
- [ ] Tests cover schema boundaries, rendering, reconciliation, dependency changes, both rollout and failure paths, and Kafka/Redis integration. Generated CRDs, samples, RBAC, and chart remain consistent.

## Open decisions

- Confirm API group and whether users need multiple installations sharing an external Kafka cluster; establish unique topics/groups and isolated Redis storage for each.
- Define which image versions and config changes are compatible with existing snapshots and mixed-version rollouts; define an explicit migration API and state backup/restore procedure before allowing disruptive changes.
- Decide whether production requires Kafka SASL/TLS, richer Redis TLS configuration, and true health endpoints; these require app changes before the CRD can honestly support them.
- Confirm resource sizing, replica counts, progress deadlines, termination window, observability integration, and Kafka partition counts for the target environment.
