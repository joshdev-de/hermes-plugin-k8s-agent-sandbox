# The Hermes side: who owns what, and when `cleanup()` runs

This plugin implements Hermes's terminal-backend interface. This page records how Hermes uses it, so changes to the plugin keep matching what Hermes expects. References are to [Hermes Agent](https://github.com/NousResearch/hermes-agent) **v1.0.6**; check them again when raising `requires_hermes`.

Hermes 1.0 moved the terminal backends from `tools/environments/` to `terminal_backends/` (with the lifecycle, process registry and credential-file code). `BaseEnvironment` keeps its published plugin-API name, `tools.environments.base` (an alias of `terminal_backends.environment` since 1.0), so the plugin imports it from there on every version. The file sync is not public API and has no alias: the plugin imports `terminal_backends.file_sync` and falls back to `tools.environments.file_sync` on 0.23.x.

Hermes 1.0.6 changed two things this plugin relies on:

- `iter_sync_files()` returns `SyncEntry` records instead of `(host_path, remote_path)` pairs, and `FileSyncManager` refuses bare pairs from `get_files_fn`. The plugin passes Hermes's own `iter_sync_files` straight through, so it gets the right shape on every version; the upload and delete callbacks still receive plain pairs and paths.
- A cached environment is reused only when its `env_type` is the backend planned for the call (`_cached_env_on_backend` in `tools/terminal_tool.py`). Hermes sets `env_type` on every environment it creates, to `terminal.backend` (`k8s_agent_sandbox`), so the plugin's environments are reused as before. The plugin must not set `env_type` itself.

## Objects and ownership

Hermes knows nothing about Kubernetes. It sees two objects:

- **`AgentSandboxProvider`**, registered once in `register()`. Hermes asks it for an environment per `task_id` (`create_environment`), and reads static properties from it (`default_cwd`, `cache_path_base`, `env_description`, `supports_streams`, …).
- **`AgentSandboxEnvironment`**, one per *active period* of a task. Hermes runs commands through it (`execute()` → `_before_execute()` + `_run_bash()`, and `exec_prefix()` for streams), then calls `cleanup()`.

**Hermes holds the environment object, not the plugin.** `create_environment()` builds it and returns it; Hermes caches it and decides when it ends:

| Holder (Hermes) | Where | Released |
| --- | --- | --- |
| `_active_environments[task_id]` | `tools/terminal_tool.py` | removed by `_unregister_env` / the idle reaper / eviction, **before** `cleanup()` is called |
| `_file_ops_cache[task_id]` (`ShellFileOperations(env)`) | `tools/builtin/files/tool.py` | cleared together with the above |
| `ProcessSession.env_ref` (background processes) | `terminal_backends/process_registry.py` | the session is settled as `lost` after `cleanup()`, but the record may keep the object alive |
| local variables (a tool call in flight, the prompt probe) | e.g. `agent/prompt_builder.py` | when the call returns |

The code is split along that line:

- **`environment.py`** holds what Hermes owns: `AgentSandboxEnvironment` and `_SandboxdProcess`, the handle for each command. It imports nothing from the plugin's `__init__.py`. An environment holds one **`Lease`** and does only Hermes's side: commands, streams (`exec_prefix`) and `cleanup()`.
- **`sandboxes.py`** manages leases and claim lifecycle. `Sandboxes.acquire()` prepares an existing or new claim and returns a `Lease`. `lease.ready()` checks the binding and remote files before commands and streams, resuming if necessary. `lease.start()` starts a command and `lease.stream_target()` resolves the address for a bridge. The last release suspends a persistent sandbox or deletes a temporary one. Each manager sweeps and deletes only claims in its scope.
- **`files.py`** uses `RemoteOnlyFiles` to clean and probe the remote directory without accessing host files, or `HermesFiles` for an enabled sync. Policy routes reject failed cleanup in either mode. An explicitly enabled sync also requires the owning profile and a compatible file-sync module.
- **`__init__.py`** registers the provider and session-deletion hook. `_sandboxes()` selects a manager per resolved policy route, or the single legacy manager, in each loaded plugin copy. `_unload()` stops their sweeps and drops the cache.
- **`settings.py`** holds the configuration: a frozen `Settings`, read from the environment once per loaded copy and handed to `Sandboxes`.

**Ownership: environment → `Lease` → `_Hold` → `Sandboxes`.** The manager tracks holds weakly. A hold carries the SDK handle and the claim's lifecycle slot, not the environment. Once attached, the environment owns process cleanup, including deferred cleanup after garbage collection. A finalizer handles abandoned standalone leases in policy mode. Capacity is returned after teardown, not merely when the lease becomes unreachable.

**Every held claim is heartbeated; the sweep runs on the same loop.** Each copy's `Sandboxes` runs one daemon thread, the **upkeep loop**, every third of the shorter of `K8S_AGENT_SANDBOX_ORPHAN_IDLE` and `K8S_AGENT_SANDBOX_MAX_IDLE`, counting only those that are on (at least 60 s). Each tick refreshes the heartbeat annotation and the deletion deadline of every held claim, whether or not commands run (background jobs, long commands, streams), and then sweeps if the copy sweeps. The loop holds the `Sandboxes` and its leases only during a tick (a weakref otherwise), runs while the copy sweeps or holds a lease, and ends otherwise; the next `acquire()` or `start_sweeping()` starts it again. A Lease keeps its `Sandboxes` alive, so the heartbeat doesn't depend on the plugin copy still being loaded. A heartbeat is what tells every orphan sweep, in any process or copy, that a claim is in use. The two settings are independent: `K8S_AGENT_SANDBOX_ORPHAN_IDLE=0` turns off the sweep, `K8S_AGENT_SANDBOX_MAX_IDLE=0` the deadline; only with both off is there no loop (and no heartbeat beyond the one at acquire).

**The Python object and the sandbox are separate things.** The object is disposable: Hermes drops it after every `cleanup()` and creates a new one on the task's next tool call. The sandbox (SandboxClaim, Sandbox, volume) lives in the cluster. Legacy names derive from `task_id`; policy names also incorporate route identity. A restarted process can reconstruct the name and read state from Kubernetes without an in-memory task index.

**Shared handles and deletion.** Active leases on the same claim in a manager share the SDK handle. Only the last release closes it. Legacy deletion goes through `SandboxClient.delete_sandbox`. A policy manager instead validates the route, claim UID and sandbox binding, and uses Kubernetes deletion preconditions. Retiring the local handle must not issue another name-only delete.

Because Hermes may still hold the object after `cleanup()`, methods must cope with a released Lease (`lease.held` is false; `ready()`, `start()` and `stream_target()` raise `Released`). `cleanup()` and `exec_prefix()` do. `_before_execute()` and `_run_bash()` don't, because Hermes takes the object out of its cache before calling `cleanup()` and doesn't run commands on it afterwards.

## How many copies of the plugin a process runs

The following describes single-pool mode. With [profile policies](profiles.md), each loaded copy caches a manager per resolved route. Each manager sweeps its own claims, including a separately scoped `default` task. The session-delete hook also acts only in its current route; moving a session does not grant access to the old volume.

A Hermes process can load the plugin module **more than once**. Every load executes the module again, with its own module globals, and calls `register()`, which creates a new provider. See `hermes_cli/plugins_loader.py` (`_directory_module_name`, `_load_directory_module`, `_evict_modules`) and `PluginContext._register_scoped_provider`:

- **One copy per profile.** Provider registrations are scoped per profile (`scope_key`). A process serving several profiles, such as a multi-profile gateway, loads the plugin once per profile, as `hermes_plugins.agent_sandbox` for the first and `hermes_plugins.agent_sandbox__home_<digest>` for each further one.
- **A new copy on every reload.** A forced rediscovery (the gateway's `reload-plugins`, a plugin install, enable or update, the auto-update tick) evicts the module and its submodules from `sys.modules` and executes it again. Hermes doesn't drop existing environments on a reload: they stay in `_active_environments`, keep working, and stay tied to the copy that created them.

So everything this documentation calls per process is really **per loaded copy**: `_sandboxes_instance`, with its settings, its leases and its upkeep loop (heartbeat and sweep). What follows from that:

- **One sweep per loaded copy:** one per profile in a multi-profile process. Each one sweeps all of the plugin's claims in the namespace. That's the same situation as several Hermes processes sharing a namespace, and the heartbeats cover it: every copy heartbeats the claims it holds, so no sweep suspends a claim another copy, process or replica still holds.
- **A reload hands the sweep over.** Hermes unloads the old copy before it loads the new one (`PluginManager.discover_and_load(force=True)`), and the old copy's `on_unload` callback (`_unload`) stops its sweep and clears `_sandboxes_instance`; the new copy starts its own in `register()`. The old copy's environments stay in Hermes's cache; their leases are then the only references to the old `Sandboxes`, whose upkeep loop keeps heartbeating their claims, so the new sweep leaves them alone. When Hermes has cleaned up the last of them, the loop ends and the old `Sandboxes` is garbage-collected.
- **"Still in use here" sees only one copy.** `release()` doesn't suspend a claim that another lease of the *same* copy still holds. If two profiles share a claim (in practice only task `default`, whose claim name doesn't depend on the profile), one profile's cleanup suspends the sandbox while the other still uses it. The other profile resumes it on its next command, as it would across processes.
- **Settings come from `os.environ`, read once per loaded copy** (`Settings.from_env()` in `_sandboxes()`); a reload reads them again. The copies share whatever the process environment holds, so with the variables set on the Deployment, all copies use the same namespace, warm pool and timeouts.

## When Hermes calls `cleanup()`

Nearly all callers go through `_cleanup_env()` in `terminal_backends/lifecycle.py`. Hermes passes `force_remove` only to backends whose `cleanup()` accepts it (Docker), so this plugin's `cleanup()` is always called without arguments.

| Trigger | Hermes code | Notes |
| --- | --- | --- |
| **Idle reaper**, checked every 60 s | `_cleanup_thread_worker` → `_cleanup_inactive_envs(terminal.lifetime_seconds)` | Only if there's no activity for `lifetime_seconds`, no foreground call in flight (`_calls_in_flight`) and no running background process on the environment. Calls `stop_idle()` instead only for `sandbox:` (hosted) keys and workspace keys whose environment has a `stop_idle()` (`_suspends_when_idle`); this plugin has none, so it always gets `cleanup()`. |
| **End of every turn**, non-persistent only | `cleanup_task_resources` (`agent/chat_completion_helpers.py`) → `cleanup_vm` | Skipped when `is_persistent_env(task_id)`, which reads the environment's **`_persistent`** attribute. So with `container_persistent: false`, the plugin deletes the claim after each turn. |
| **Session close**: `AIAgent.close()` | `_close_task_resources` (`agent/client_lifecycle.py`) → `cleanup_vm(session_id)` | TUI session teardown, gateway session eviction/reset, end of a cron job, a delegated sub-agent finishing, gateway shutdown. This is **not** a session delete. |
| **Process exit** | `atexit` `_atexit_cleanup` (`tools/terminal_tool.py`) and gateway shutdown (`gateway/run_shutdown.py`) → `cleanup_all_environments` | Doesn't happen on SIGKILL, OOM or node loss. The orphan sweep covers those. |
| **Backend degraded** (`EnvironmentConnectionError`) | `_degraded_result` → `_evict_environment_for_task` | The next call creates a new environment. For a persistent task this means suspend, then resume. |
| **Prompt backend probe** | `agent/prompt_builder.py`: `task_id="prompt-backend-probe"`, runs `uname`, then `cleanup()` right away | This is why `create_environment` treats only the exact `prompt-backend-probe` task as non-persistent. |
| **Session cwd / policy changes** | `tui_gateway/session_workdir.py`, `gateway/session_policy_refresh.py` → `cleanup_vm` | Suspend, then resume on the next command. |
| **Sandbox image switch** | `hermes_cli/sandbox_image_switch.py` → `_evict_environment_for_task` | Docker-oriented, but reaches any backend. |
| **Garbage collection** | `BaseEnvironment.__del__` → `cleanup()` | Why `cleanup()` must be idempotent. |

So `cleanup()` runs many times over a session's life, possibly from different threads, and Hermes never "un-cleans" an environment. The next use is always a new `create_environment()` call. The session's end for good is a separate signal: the `on_session_delete` hook. With `reason="archive"` (the session is hidden, still resumable) and `reason="profile_repair"` (`hermes sessions repair-profiles` moved it to another profile under the same id, and claims are named by session id alone), the plugin keeps the sandbox; every other reason deletes it.

## What `cleanup()` must do

Hermes's written contract is short:

- `BaseEnvironment.cleanup()`: *"Release backend resources (container, instance, connection). Raise only while the sandbox may still be live."*
- `website/docs/developer-guide/terminal-environment-plugin.md`: *"called on session teardown / idle reaping"*, with persistence *"mirroring the built-in cloud backends"*.
- `cleanup_stops_processes = True` (the default, which this plugin keeps): once `cleanup()` returns, the background processes started through that object are gone, and Hermes marks them `lost`.

What survives is decided by `container_persistent`, following the built-in backends:

| Backend | `persistent=True`: compute | Files | Processes | `persistent=False` |
| --- | --- | --- | --- | --- |
| Daytona | stopped | kept | gone | deleted |
| Modal | terminated | snapshot, restored on next create (`ttl=None`) | gone | deleted |
| Vercel | stopped | snapshot | gone | deleted |
| Docker (persist mode) | **left running** | kept | keep running | stopped and removed |
| **k8s_agent_sandbox** | **suspended** (pod deleted) | **volume kept** | gone | **claim deleted** |

With `persistent=True`, the expected behaviour is that **files survive, compute stops and processes die**. This plugin matches that, most closely Daytona's stop-and-resume-by-name. `K8S_AGENT_SANDBOX_SUSPEND_IDLE=false` gives Docker's behaviour (the pod keeps running).

## Where the plugin deliberately differs

- **No `sync_back`.** Modal, Daytona and Vercel pull changes under `~/.hermes` back to the host on cleanup (`FileSyncManager.sync_back`). This plugin passes no `bulk_download_fn`: the copy is one-way, like Docker's read-only mounts, so a sandbox can't write into Hermes's home. Changes the sandbox makes to those files are lost.
- **The data's lifetime is capped.** Modal snapshots with `ttl=None` because "Hermes owns its lifetime". This plugin has the controller delete a claim (and its volume) `K8S_AGENT_SANDBOX_MAX_IDLE` after a Hermes process last held it (30 days by default), even if Hermes still considers the session resumable, for example an archived one. That's a safety net against leaked claims: a Hermes killed while holding a non-persistent claim, a missed `on_session_delete`, the gateway's `default` task. The heartbeat moves the claim's `shutdownTime` forward, so a session in use is never deleted.
- **A failed suspend doesn't raise.** If suspending fails, `cleanup()` logs a warning and returns, so Hermes marks the processes `lost` while the pod may still run them. They're unreachable anyway (`_sandbox` is already `None`), and the orphan sweep suspends the pod later.
- **Work Hermes doesn't see:** the heartbeat of every held claim and the orphan sweep (for when Hermes dies without calling `cleanup()`), resuming a sandbox another process suspended while it was in use (`lease.ready()`, before every command and stream), and the deletion after `K8S_AGENT_SANDBOX_MAX_IDLE` without use.