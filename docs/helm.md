# One Helm release per sandbox workload class

The optional [chart](../charts/hermes-sandbox) replaces the sandbox template, warm pool and gateway Role/RoleBinding in [the examples](../examples/kubernetes). Don't apply both to the same namespace. It does **not** install Hermes, the plugin, ServiceAccounts, namespaces, storage drivers, a RuntimeClass or the controller.

Use an existing, dedicated namespace per class. The release name (a DNS label without dots) names both the `SandboxTemplate` and `SandboxWarmPool`. The release namespace contains the claims, sandboxes, RBAC and optional quota. Use the same pair for the profile's `warmpool` and `namespace`, or `K8S_AGENT_SANDBOX_WARMPOOL` and `K8S_AGENT_SANDBOX_NAMESPACE` for a single pool.

## Render and check

Prerequisites: Helm 3, the [Agent Sandbox v1.0.12 controller and extensions](https://github.com/kubernetes-sigs/agent-sandbox/releases/download/v1.0.12/sandbox-with-extensions.yaml), a `gvisor` RuntimeClass backed by `runsc`, a policy-enforcing CNI, dynamic storage, and the existing Hermes gateway in a separate namespace. Review [values.yaml](../charts/hermes-sandbox/values.yaml); match the image to Hermes and sandboxd to the controller and SDK.

For example, save as `batch.yaml` (replace the selector, gateway identity and StorageClass with your own):

```yaml
gateway:
  namespace: agents
  serviceAccount: runner
  podLabels: {app.kubernetes.io/name: runner}
nodeSelector: {workload: sandbox}
storage: {className: nfs-csi, accessMode: ReadWriteMany, size: 8Gi}
replicas: 2
quota: {enabled: true, pods: 8, claims: 32}
```

From the repository root, these checks run without a cluster:

```sh
helm lint --strict charts/hermes-sandbox -n sandbox-batch -f batch.yaml
helm template batch charts/hermes-sandbox -n sandbox-batch -f batch.yaml
python -m pytest -q tests/test_chart.py  # plugin test environment; put helm on PATH
```

After review, an operator can run `helm upgrade --install batch charts/hermes-sandbox -n sandbox-batch -f batch.yaml`. Check `kubectl -n sandbox-batch get sandboxwarmpools,networkpolicies,resourcequotas,pods,pvc` before routing sessions. `Recreate` replaces stale **unclaimed** sandboxes, not sessions already claimed. Drain sessions before uninstalling: removing the template can also remove its managed network policy.

## Storage and capacity

- Each sandbox gets its own PVC, including on NFS. An empty `storage.className` uses the cluster default. Check provisioner isolation, reclaim policy and write permissions with root squashing, including creation of the `workspace` and `home` subdirectories. Don't mount a shared export directly. `/root/.hermes` is an `emptyDir`.
- `replicas` is idle inventory, **not** a concurrency limit. `0` requests no prewarming. Budget for warm pods, concurrent sessions, probes, replacements and RuntimeClass overhead. Requests and limits apply to the init container as well as the main container.
- `quota.enabled` adds a namespace-wide `ResourceQuota` on pods, SandboxClaim count, and total CPU/memory requests and limits. Suspended claims still count and keep storage. This doesn't cap PVC bytes; add a storage quota separately if needed.
- A profile's `max_active` limits local acquisitions, not the whole cluster. Kubernetes can reject a claim immediately at admission or accept it but later deny a controller-created pod. Check quota usage and namespace events if readiness times out. Allow headroom across all gateway processes.

## Isolation and API admission

- The controller-managed policy admits TCP 8080/9090 only from pods matching **both** the gateway namespace and labels (`app: hermes` when `podLabels` is empty). Egress is only TCP/UDP 53 to `k8s-app: kube-dns` in `kube-system`. Verify DNS topology, CNI enforcement and other additive policies. Protect gateway pod labels; they are not ServiceAccount authentication. Consider a namespace-wide default deny before creating any pods.
- Commands run as root under gVisor, not under the Kubernetes Restricted Pod Security Standard. The chart does not mount secrets, host paths or API tokens. Keep profile `sync_files` off for untrusted work: plugin file sync is separate from Kubernetes mounts and can copy credentials.
- Treat the gateway as trusted. RBAC cannot restrict `patch` to individual fields. Use API admission to restrict gateway Sandbox changes to `spec.operatingMode`, claim creation to the intended `spec.warmPoolRef.name`, and claim updates to required heartbeat/lifecycle metadata. Block unapproved `additionalPodMetadata` and injection. Enforce gVisor, approved images, no privileged/host access or credentials, and the expected security context on resulting pods too. Account for controller writes. Rendering checks structure, not admission, scheduling or network isolation.

## Optional Prometheus metrics

Give an existing [kube-state-metrics](https://github.com/kubernetes/kube-state-metrics/blob/main/docs/metrics/extend/customresourcestate-metrics.md) instance the [example config](../charts/hermes-sandbox/examples/kube-state-metrics.yaml) via `--custom-resource-state-config-file` or merge its resource entry into your config once. This file is **not** a manifest to apply. Its reader needs list/watch on CRDs and `sandboxwarmpools.extensions.agents.x-k8s.io` in the monitored scope; don't add these rights to Hermes. Scrape kube-state-metrics, not sandbox pods.

For a persistent warm-pool shortfall, alert on `hermes_sandbox_pool_ready < hermes_sandbox_pool_desired` for several minutes. The gauges identify namespace and pool, not users or claims. A missing ready count is treated as zero. Compare `kube_resourcequota` used and hard values separately for quota pressure.
