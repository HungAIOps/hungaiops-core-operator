# RCA Operator Helm chart

Install the operator and its `VectorPipeline` and `VectorTargetConfig` CRDs:

```sh
helm install rca-operator ./deploy/chart \
  --namespace rca-operator-system \
  --create-namespace \
  --set image.tag=v1.0.0
```

The chart defaults to `ghcr.io/hungaiops/hungaiops-core-operator:latest`.
The image workflow publishes the tag name on tag pushes, so set `image.tag`
to a tag that has already been published. For example:

```sh
helm upgrade --install rca-operator ./deploy/chart \
  --namespace rca-operator-system \
  --create-namespace \
  --set image.tag=v1.0.0
```

The chart installs the cluster-scoped RBAC required by the controllers.
It also creates a namespaced Role for controller-runtime's leader-election
Lease.
Set `rbac.create=false` and provide an equivalent ClusterRole and
ClusterRoleBinding separately if RBAC is managed outside Helm. If
`serviceAccount.create=false`, set `serviceAccount.name` to the existing
service account.

The CRDs are stored under Helm's `crds/` directory. Helm installs them on
initial installation but does not upgrade or delete CRDs. Apply updated CRD
manifests separately before upgrading the operator when an API change requires
it. Uninstalling the release leaves the CRDs and their custom resources intact.

Metrics are available on port 8080 inside the pod. Set
`metricsService.enabled=true` to create a ClusterIP service for scraping.
The health and readiness probes use port 8081.

Set `topologySpreadConstraints` to spread operator replicas across nodes or
zones. The list is empty by default. This values override prefers spreading
replicas across nodes for a release named `rca-operator`:

```yaml
topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        app.kubernetes.io/name: rca-operator-chart
        app.kubernetes.io/instance: rca-operator
```

Set the instance label to your Helm release name and the name label to
`nameOverride` if you use it.

Create a `VectorTargetConfig` after the operator is installed and before
installing the Vector chart. The operator creates its ConfigMap in the target
DaemonSet's namespace, including when that DaemonSet has not been installed
yet. Configure the Vector chart to mount the same ConfigMap:

```yaml
existingConfigMaps:
  - <configMap.name>
```

For example, if `spec.configMap.name` is `vector-agent-a-config`, set
`existingConfigMaps: [vector-agent-a-config]` in the Vector chart values.
The DaemonSet must start Vector with `--config-dir` and `--watch-config` for
hot reload to work.
