# Profile policies for a shared Hermes gateway

Use this when several profiles share one Hermes process but need different warm pools,
network access or budgets. Without `K8S_AGENT_SANDBOX_PROFILES` the plugin uses the
single namespace, warm pool and file-copy behavior described in the [README](../README.md).

## Configure

**Do not use the example Deployment as shipped.** Its `v0.1.1` pin ignores the policy
file and copies configured credential files. Replace its installer, including the
fallback to a previously installed revision, before applying any manifests.

1. Provision a dedicated sandbox namespace and pool per trust boundary. Follow the
   [Helm guide](helm.md) or adapt the [manifests](../examples/kubernetes/). Bind the
   gateway ServiceAccount only in the chosen namespaces. Keep the sandbox pod tokenless,
   set resource limits, enforce quotas and allow inbound sandboxd connections only from
   the gateway. Start with no sandbox egress; prefer a narrow service or a gateway-side
   tool over handing the sandbox cluster or LAN credentials.
2. [Install and verify](../README.md#3-install-the-plugin-in-hermes) a reviewed commit
   that supports profile policies and defaults to no file sync in policy mode. Enable
   the plugin and set `terminal.backend: k8s_agent_sandbox` **for each profile**.
   Use in-process plugin isolation. Mount an operator-owned, read-only
   JSON file in Hermes (not in the sandbox), and set `K8S_AGENT_SANDBOX_PROFILES` on
   the Hermes process to its absolute path. Example: [`profile-check.json`](../examples/profile-check.json).

```json
{
  "default": {"namespace": "sandbox-check", "warmpool": "check", "max_active": 1},
  "reports": {"namespace": "sandbox-reports", "warmpool": "light", "max_active": 2, "queue_timeout": 5}
}
```

3. Check that your Hermes build supplies `hermes_cli.profiles.current_profile_name()`
   in the contexts that create environments and delete sessions. The plugin resolves
   the bound name at call time, **not** from task text or a caller-supplied task ID.
   A conflicting `profile:<name>:` prefix fails. `default` is an ordinary route, not
   a wildcard. If an unbound context resolves to `default` in Hermes, that route is
   available there too: omit it unless needed, or give it minimal privileges.

Each entry requires `namespace` and `warmpool` (DNS labels) and `max_active` (positive
integer). `queue_timeout` is an integer in seconds from 0 (default: reject immediately)
to 300. `sync_files` defaults to `false`: the plugin skips enumerating and copying host
skills, cache and credentials. Set it to `true` only for trusted routes that require
**all** of the normal copies. This does not control environment variables, mounts,
command arguments, tools or secrets supplied by other components.

Settings for connection, suspension and retention still come from the global environment.
An unreadable, empty, invalid or duplicate-key policy or an unlisted profile blocks new
environments. The plugin never retries with a legacy pool or a local shell. Removing the
variable entirely selects legacy mode on restart; enforce its presence in your deployment.
A valid policy is cached per plugin copy. Drain existing sessions and reload all copies
or restart Hermes after changing it; a reload does not revoke existing leases.

## What is limited

- The gate counts distinct claims from before SDK acquisition until cleanup finishes.
  Leases for the same claim share a slot. New claims wait in FIFO order up to the
  configured timeout, then raise `TimeoutError`. This does not bound SDK latency,
  commands inside a sandbox or the number of waiting threads. Prefer zero on a busy
  gateway. Idle environments and internal probes count too. Tune `terminal.lifetime_seconds`.
- The limit is **per profile manager in one loaded plugin copy**, not a distributed
  semaphore. Replicas and reloads can have separate gates. Use Kubernetes ResourceQuota
  for a hard namespace budget. Include warm spares, claims in transition, suspended
  volumes and retained data. A released slot does not prove pod or PVC deletion.
- INFO logs include `admission`, `namespace`, `active`, `queued` and `wait_ms` at each
  decision. Track rejections alongside pod throttling, OOM kills and quota usage.
- Profile, pool and file-sync mode scope claim identity within a namespace. Session
  deletion and orphan sweeps select only that route. Each plugin copy starts sweeping
  a route only when it first resolves it: registration tries the currently bound
  profile, not every entry. After restart, unused routes may have no sweeper until
  an environment request or session deletion resolves them. A changed route or profile move
  does not migrate data. Old claims may need manual cleanup or controller expiry;
  inspect and back up volumes before a cutover. Keep `K8S_AGENT_SANDBOX_MAX_IDLE` enabled.
- This is a **terminal provider**, not a process supervisor. It cannot force Hermes
  to select it, prevent another plugin or cron launcher from spawning local processes,
  or constrain an administrator who controls the gateway or the Kubernetes API.
  Audit all entry points and backend selection separately. Profiles share a trusted
  gateway identity; for mutually untrusted tenants use separate identities and gateways.

## Verify before rollout

Before rollout, compare `k8s_agent_sandbox.revision` in each target profile's
`$HERMES_HOME/plugins/.install-metadata.json` with the reviewed full commit SHA.
Stop if it is absent or differs. The check below loads its own checkout, **not** the
gateway's installed plugin. Run it from that same reviewed revision in a disposable
default Hermes home with the plugin dependencies installed:

```sh
export K8S_AGENT_SANDBOX_PROFILES="$PWD/examples/profile-check.json"
python examples/check_profiles.py
```

This imports the real Hermes profile API and tests binding, rejection and restoration.
It does **not** start a gateway or contact Kubernetes. For a live provider check, run
in a disposable in-cluster Hermes pod with only test RBAC, a `check` pool in
`sandbox-check`, and no user credentials. With **one warm pod**, allow quota for at
least **3 pods and 2 SandboxClaims**, plus corresponding CPU, memory and storage.
The first claim and pod can still be terminating when the next claim is created
and the controller replenishes the pool, even with `max_active: 1`:

```sh
python examples/check_profiles.py --live
```

Live mode creates temporary claims, checks the remote hostname and token mount, rejects
a second task at capacity and runs another after cleanup. Inspect claims, pods and
volumes afterward, including on failure. Separately exercise real gateway turns, file
and code tools, delegated tasks and session cleanup. In a test deployment deny claim
creation and verify a fresh task fails without writing its marker on the gateway.
Check egress denial and runtime isolation on the actual cluster. Roll back by draining
the test deployment and restoring the prior configuration, not by silently changing
an affected task to local execution.
