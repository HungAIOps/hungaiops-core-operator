# RCA Operator Helm chart

Install the operator and its `VectorPipeline` CRD:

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

The CRD is stored under Helm's `crds/` directory. Helm installs it on initial
installation but does not upgrade or delete CRDs. Apply updated CRD manifests
separately before upgrading the operator when an API change requires it.
Uninstalling the release leaves the CRD and its custom resources intact.

Metrics are available on port 8080 inside the pod. Set
`metricsService.enabled=true` to create a ClusterIP service for scraping.
The health and readiness probes use port 8081.
