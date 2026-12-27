"""This plugin's sandboxes: everything it does with SandboxClaims, Sandboxes and their pods.

    Sandboxes(cluster, sdk, settings, files=...)    one per loaded copy of the plugin
      .acquire(task_id, persistent=...) -> Lease    the task's sandbox, running, with Hermes's files
      .start_sweeping() / .stop_sweeping()          the orphan sweep of this copy, on the upkeep loop
      .sweep()                                      suspend sandboxes no Hermes process holds
      .delete_session(session_id)                   delete a session's claims, volumes included

    Lease                                           one environment's hold on its sandbox
      .ready()                                      before every command: running, files present
      .start(command, timeout=...)                  start a command on sandboxd: its process handle
      .stream_target()                              ready, then sandboxd's gRPC address for streams
      .release()                                    suspend, keep or delete; idempotent

The SDK's Sandbox handle stays in here: callers see commands and addresses, not the SDK.

Talks to a Kubernetes ``CustomObjectsApi`` (``cluster``) and the agent-sandbox SDK's
``SandboxClient`` (``sdk``), both handed in, with the copy's ``settings.Settings``. Imports nothing
from Hermes; ``files`` makes the object that puts Hermes's files into a sandbox (files.HermesFiles).

The upkeep loop, one daemon thread per copy, is the orphan protocol's clock: every tick it writes
the heartbeat of each claim a Lease here holds, then sweeps if this copy sweeps. A heartbeat is what
tells every sweep, in any process or copy, that a claim is in use; it also moves the claim's
deletion deadline (``spec.lifecycle.shutdownTime``) to ``max_idle`` from now. The loop runs while
this copy sweeps or holds a lease: an unloaded copy stops sweeping but keeps heartbeating the claims
its environments, still in Hermes's cache, hold, until Hermes cleans them up.
"""

from __future__ import annotations

import hashlib
import logging
import re
import threading
import time
import weakref
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Callable, Optional, Protocol

from .admission import Admission, Slot

if TYPE_CHECKING:
    from .settings import Settings

logger = logging.getLogger(__name__)

CLAIMS = ("extensions.agents.x-k8s.io", "v1beta1", "sandboxclaims")
SANDBOXES = ("agents.x-k8s.io", "v1beta1", "sandboxes")
MANAGED_BY = {"app.kubernetes.io/managed-by": "hermes-k8s-agent-sandbox"}
ROUTE_LABEL = "hermes-k8s-agent-sandbox-route"
SESSION_LABEL = "hermes-k8s-agent-sandbox-session"   # hash of the Hermes session id (label values max 63 chars)
HEARTBEAT = "hermes-k8s-agent-sandbox-heartbeat"     # claim annotation: last time a Hermes process held it
NEW_CLAIM_TIMEOUT = 180                          # seconds for a warm-pool claim to become Ready


def upkeep_interval(orphan_idle: int, max_idle: int) -> int:
    """Seconds between upkeep ticks: three heartbeats per period of the shorter of the two settings
    that are on, so a held claim never looks orphaned to any sweep nor reaches its deletion deadline
    (min. 60). 0 when both are off: nothing reads heartbeats then."""
    periods = [p for p in (orphan_idle, max_idle) if p]
    return max(60, min(periods) // 3) if periods else 0


class Released(RuntimeError):
    """The lease was released; its environment was cleaned up."""


class Files(Protocol):
    def ensure(self, sandbox: Any, *, fresh: bool = False) -> None: ...


# --- Names and labels ------------------------------------------------------------------------------

def claim_name(task_id: str) -> str:
    """A stable, DNS-1123-safe SandboxClaim name for a Hermes task id."""
    slug = re.sub(r"[^a-z0-9-]+", "-", task_id.lower()).strip("-")[:40] or "task"
    digest = hashlib.sha256(task_id.encode()).hexdigest()[:8]
    return f"hermes-{slug}-{digest}"


def labels(task_id: str) -> dict[str, str]:
    """Labels for a task's claim: what sweep() and delete_session() find it by."""
    result = dict(MANAGED_BY)
    session_id = _session_id(task_id)
    if session_id:
        result[SESSION_LABEL] = _session_label(session_id)
    return result


def _session_id(task_id: str) -> Optional[str]:
    """The Hermes session id a task belongs to: task ids look like 'session:<origin...>:<session_id>'."""
    task_id = re.sub(r"^profile:[^:]+:", "", task_id, count=1)
    if task_id.startswith("session:") and ":" in task_id:
        return task_id.rsplit(":", 1)[1] or None
    return None


def _session_label(session_id: str) -> str:
    return hashlib.sha256(session_id.encode()).hexdigest()[:32]


def _is_not_found(e: Exception) -> bool:
    return getattr(e, "status", None) == 404


def _stamp(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_time(value: Any) -> Optional[float]:
    if not isinstance(value, str) or not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _claim_sandbox_name(claim: dict) -> Optional[str]:
    """The Sandbox a claim is bound to (warm-pool sandboxes keep their own names)."""
    name = ((claim.get("status") or {}).get("sandbox") or {}).get("name")
    return name or ((claim.get("metadata") or {}).get("annotations") or {}).get("agents.x-k8s.io/sandbox-name")


@dataclass(frozen=True)
class _Binding:
    """Identity, not resourceVersion: status updates are fine, replacements are not."""
    claim: str
    uid: str
    session: str | None
    sandbox: str | None
    sandbox_uid: str | None


def _preconditions(meta: dict) -> dict[str, str]:
    if not all(isinstance(meta.get(k), str) and meta[k] for k in ("uid", "resourceVersion")):
        raise PermissionError("missing Kubernetes object identity")
    return {"uid": meta["uid"], "resourceVersion": meta["resourceVersion"]}


class Sandboxes:
    """This plugin's sandboxes in one namespace, for one loaded copy of the plugin."""

    def __init__(self, cluster: Any, sdk: Any, settings: "Settings", *, files: Callable[[], Files],
                 interval: Optional[float] = None):
        """``interval``: seconds between upkeep ticks, by default
        ``upkeep_interval(orphan_idle, max_idle)``; tests shorten it, or pass 0 for no upkeep loop.
        Always 0 when both are 0."""
        self._cluster = cluster
        self._sdk = sdk
        self.settings = settings
        self.namespace = settings.namespace
        self._route = None
        if settings.profile:
            # A sync-policy change must not reuse a volume that may contain copied credentials.
            identity = f"{settings.profile}\0{settings.warmpool}\0{settings.sync_files}"
            self._route = _session_label(identity)
        self._files = files
        self._admission = Admission(settings.max_active, settings.queue_timeout, self.namespace)
        default = upkeep_interval(settings.orphan_idle, settings.max_idle)
        self._interval = 0 if not default else default if interval is None else interval
        self._lock = threading.RLock()   # protects the weak registry and upkeep flags; never held for I/O
        self._leases: weakref.WeakSet[_Hold] = weakref.WeakSet()
        self._sweeping = False           # this copy sweeps (start_sweeping() until stop_sweeping())
        self._upkeep = False             # the upkeep loop runs

    def acquire(self, task_id: str, *, persistent: bool) -> "Lease":
        """The task's sandbox, running and Ready, heartbeating, with Hermes's files copied in.

        Creates the claim from the warm pool, or adopts it (with its volume) if it exists, setting
        it running first if it was suspended. Raises what the SDK raises (timeout, API error);
        nothing is held then.
        """
        claim = claim_name(task_id) if not self._route else "hermes-" + _session_label(f"{self._route}:{task_id}")
        slot, generation = self._admission.reserve(claim, _session_id(task_id))
        hold = _Hold(self, slot, claim, persistent)
        try:
            with slot.lock:
                slot.check(generation)
                lease = self._acquire(task_id, hold, generation)
                slot.check(generation)
                return lease
        except BaseException:
            hold.release()
            raise

    def _acquire(self, task_id: str, hold: _Hold, generation: int) -> Lease:
        claim = hold.claim
        # A suspended claim isn't Ready, so adopting it would wait out the timeout: set it running
        # first, then let create_sandbox wait for the new pod.
        expected = labels(task_id)
        if self._route:
            expected[ROUTE_LABEL] = self._route
        resumed, binding = self._resume(claim, expected)
        try:
            sandbox = self._sdk.create_sandbox(
                warmpool=self.settings.warmpool,
                namespace=self.namespace,
                claim_name=claim,
                labels=expected,
                adopt_existing=True,
                shutdown_after_seconds=self.settings.max_idle or None,
                sandbox_ready_timeout=self.settings.resume_timeout if resumed else NEW_CLAIM_TIMEOUT,
            )
        except BaseException:
            if self._route:
                # The SDK records explicit names before creating or watching the claim.
                self._retire_sdk_handle(claim, None)
            raise
        hold.sandbox = sandbox
        if self._route:
            # The SDK pins its watch to the claim UID but returns only the two names.
            current, _ = self._binding(self._get(CLAIMS, claim), expected)
            if (current.claim != claim or sandbox.claim_name != claim or not current.sandbox
                    or current.sandbox != sandbox.sandbox_id
                    or binding and (binding.uid != current.uid or binding.sandbox and binding != current)):
                raise PermissionError("sandbox binding changed during acquisition")
            self._check_held(claim, current)
            hold.binding = binding = current
        hold.slot.check(generation)
        if resumed:
            if binding:
                self._wait_running(sandbox, binding, resumed)
            else:
                sandbox.resume(timeout=self.settings.resume_timeout)
        lease = Lease(hold, self._files())
        with self._lock:
            self._leases.add(hold)
            self._start_upkeep()
        try:
            self._heartbeat(claim, binding)
        except Exception as e:
            logger.warning("k8s_agent_sandbox: heartbeat for %s failed: %s", claim, e)
        logger.info("k8s_agent_sandbox: task %s uses claim %s/%s%s", self._route or task_id, self.namespace, claim,
                    " (resumed)" if resumed else "")
        hold.slot.check(generation)
        lease.ready()
        if binding:
            lease._held()   # sync can take time; do not hand out a stale handle
        return lease

    def start_sweeping(self) -> None:
        """Sweep on every upkeep tick from now on (the first one interval from now), until
        ``stop_sweeping()``. Nothing when the sweep is off (``orphan_idle`` 0)."""
        if not self.settings.orphan_idle:
            return
        with self._lock:
            self._sweeping = True
            self._start_upkeep()

    def stop_sweeping(self) -> None:
        """No more sweeps from this copy (its unload). Held claims keep their heartbeat; the upkeep
        loop ends once none is held."""
        with self._lock:
            self._sweeping = False

    def sweep(self, *, now: Optional[float] = None) -> int:
        """Suspend running sandboxes of this plugin's claims that no Hermes process has held for
        ``orphan_idle`` seconds: left behind when Hermes was killed or restarted without cleaning up, or
        created outside any session (the gateway's ``default`` task). Claims held here are never
        suspended. Returns how many it suspended."""
        idle = self.settings.orphan_idle
        if not idle:
            return 0
        now = time.time() if now is None else now
        suspended = 0
        for claim in self._list(CLAIMS, MANAGED_BY):
            meta = claim.get("metadata") or {}
            if not meta.get("name") or meta.get("deletionTimestamp"):
                continue
            last = (_parse_time((meta.get("annotations") or {}).get(HEARTBEAT))
                    or _parse_time(meta.get("creationTimestamp")))
            sandbox_name = _claim_sandbox_name(claim)
            if last is None or now - last < idle or not sandbox_name:
                continue
            slot = self._admission.slot(meta["name"])
            if not slot.lock.acquire(blocking=False):
                continue   # adoption or cleanup in progress
            try:
                if self._held_here(meta["name"]):
                    continue
                binding = self._binding(claim)[0] if self._route else None
                if self._set_operating_mode(sandbox_name, "Suspended", binding, listed=meta):
                    suspended += 1
                    logger.info("k8s_agent_sandbox: suspended %s (claim %s): unused for %d s",
                                sandbox_name, meta.get("name"), int(now - last))
            except Exception as e:
                logger.warning("k8s_agent_sandbox: suspending %s failed: %s", sandbox_name, e)
            finally:
                slot.lock.release()
        return suspended

    def _held_here(self, claim: str) -> list[_Hold]:
        with self._lock:
            return [hold for hold in self._leases if hold.claim == claim and hold.held]

    def _check_held(self, claim: str, binding: _Binding | None) -> None:
        if any(hold.binding != binding for hold in self._held_here(claim)):
            raise PermissionError("sandbox binding changed under an active lease")

    def delete_session(self, session_id: str) -> list[str]:
        """Delete the claims of a Hermes session; their Sandbox, pod and volume go with
        them (suspended or not), and so does a connection this copy holds to one. Returns the
        deleted claim names; raises if listing them fails."""
        deleted = []
        with self._admission.deleting(session_id):
            for item in self._list(CLAIMS, {**MANAGED_BY, SESSION_LABEL: _session_label(session_id)}):
                name = item["metadata"]["name"]
                slot = self._admission.slot(name)
                with slot.lock:
                    holds = self._held_here(name)
                    if self._route:
                        try:
                            binding, _ = self._binding(item)
                            if any(h.binding != binding for h in holds):
                                continue
                            self._delete(binding)
                        except Exception as e:
                            if not isinstance(e, PermissionError) and getattr(e, "status", None) not in (404, 409):
                                raise
                            logger.warning("k8s_agent_sandbox: skipping changed claim %s: %s", name, e)
                            continue
                    else:
                        self._sdk.delete_sandbox(name, namespace=self.namespace)
                    for hold in holds:
                        hold.release(deleted=True)
                    deleted.append(name)
        return deleted

    # --- Upkeep loop ------------------------------------------------------------------------------

    def _start_upkeep(self) -> None:
        """Under ``self._lock``: start the upkeep loop unless it runs, or it has nothing to do (both
        the sweep and the deletion deadline off)."""
        if self._upkeep or not self._interval:
            return
        self._upkeep = True
        threading.Thread(target=Sandboxes._upkeep_loop, args=(weakref.ref(self), self._interval),
                         daemon=True, name="agent-sandbox-upkeep").start()

    @staticmethod
    def _upkeep_loop(pool_ref: "weakref.ref[Sandboxes]", interval: float) -> None:
        """Every ``interval`` seconds: refresh the heartbeat of every claim held here, whether or not
        commands run (background jobs, long commands, streams), then sweep if this copy sweeps.
        Ends when it neither sweeps nor holds a claim; the next acquire() or start_sweeping()
        starts it again. Holds the Sandboxes and its leases only during a tick, so a lease Hermes
        drops is collected and its claim ages out, and so is an unloaded copy's Sandboxes."""
        while True:
            time.sleep(interval)
            pool = pool_ref()
            if pool is None:
                return
            with pool._lock:
                claims = {(lease.claim, lease.binding) for lease in list(pool._leases) if lease.held}
                sweeping = pool._sweeping
                if not claims and not sweeping:
                    pool._upkeep = False
                    return
            for claim, binding in claims:
                slot = pool._admission.slot(claim)
                if not slot.lock.acquire(blocking=False):
                    continue
                try:
                    if pool._admission.is_deleting(slot):
                        continue  # don't race a session deletion between LIST and DELETE
                    if any(h.binding == binding for h in pool._held_here(claim)):
                        pool._heartbeat(claim, binding)
                except Exception as e:   # the next tick retries; three per idle period leave room
                    logger.warning("k8s_agent_sandbox: heartbeat for %s failed: %s", claim, e)
                finally:
                    slot.lock.release()
            if sweeping:
                try:
                    pool.sweep()
                except Exception as e:
                    logger.warning("k8s_agent_sandbox: orphan sweep failed: %s", e)
            del pool

    def _retire_sdk_handle(self, claim: str, sandbox: Any) -> None:
        # SDK 1.0.12: close_connection leaves both entries behind. The public
        # list_active_sandboxes() pops by name across *all* claims (racing other
        # slots) and never prunes explicit names. Under this claim's slot lock,
        # retire only our exact inactive handle, without a name-only DELETE.
        try:
            key = (self.namespace, claim)
            registry = self._sdk._active_connection_sandboxes
            if sandbox is not None and sandbox.is_active:
                return
            if registry.get(key) is sandbox:  # failed create: only if no handle owns the name
                registry.pop(key, None)
                self._sdk._explicit_claims.discard(key)
        except Exception as e:  # SDK bookkeeping must not prevent guarded cleanup
            logger.warning("k8s_agent_sandbox: retiring SDK handle for %s failed: %s", claim, e)

    def _release(self, lease: _Hold, sandbox: Any, deleted: bool) -> None:
        """The last lease on a claim here suspends it (persistent) or deletes it; never raises."""
        with self._lock:
            self._leases.discard(lease)
        others = self._held_here(lease.claim)
        if others:
            logger.info("k8s_agent_sandbox: keeping claim %s running: still in use here", lease.claim)
            # A rejected adoption can return a new handle while older leases still hold the claim.
            if not self._route or any(other.sandbox is sandbox for other in others):
                return
        if deleted and not self._route:
            return   # legacy SDK delete already closed the handle
        if not self._route and not lease.persistent:
            # Through the SDK, which also closes its connection; it logs its own errors, and the
            # claim's deadline (last heartbeat + max idle) still applies.
            self._sdk.delete_sandbox(lease.claim, namespace=self.namespace)
            logger.info("k8s_agent_sandbox: deleted claim %s", lease.claim)
            return
        try:
            sandbox.close_connection()
        except Exception as e:
            logger.warning("k8s_agent_sandbox: closing the connection to %s failed: %s", lease.claim, e)
        if self._route:
            self._retire_sdk_handle(lease.claim, sandbox)
        if others or deleted or (self._route and not lease.binding):
            return   # still held, already deleted, or adoption failed before ownership was established
        if not lease.persistent:
            try:
                self._delete(lease.binding)
            except Exception as e:  # noqa: BLE001 - release cannot raise into Hermes
                logger.warning("k8s_agent_sandbox: deleting %s failed: %s", lease.claim, e)
            return
        # Keep the claim: the next lease for this task adopts it. Hermes cleans up when the
        # environment went idle, at the end of a session and at process exit: the pod goes, the
        # volume stays.
        if not self.settings.suspend_idle:
            logger.info("k8s_agent_sandbox: keeping claim %s running (persistent)", lease.claim)
            return
        try:
            if self._set_operating_mode(sandbox.sandbox_id, "Suspended", lease.binding):
                logger.info("k8s_agent_sandbox: suspended %s (claim %s kept)", sandbox.sandbox_id, lease.claim)
        except Exception as e:   # the sweep retries later: this claim's heartbeat stopped
            logger.warning("k8s_agent_sandbox: suspending %s failed: %s", lease.claim, e)

    # --- Custom objects ----------------------------------------------------------------------------

    def _get(self, kind: tuple[str, str, str], name: str) -> dict:
        return self._cluster.get_namespaced_custom_object(*kind[:2], self.namespace, kind[2], name)

    def _list(self, kind: tuple[str, str, str], selector: dict[str, str]) -> list[dict]:
        if self._route:
            selector = {**selector, ROUTE_LABEL: self._route}
        result = self._cluster.list_namespaced_custom_object(
            *kind[:2], self.namespace, kind[2], label_selector=",".join(f"{k}={v}" for k, v in selector.items()))
        # Legacy installations cannot sweep or delete a policy-managed claim either.
        owned = []
        for item in result.get("items", []):
            if self._route:
                try:
                    self._check_route(item, selector)
                except PermissionError:
                    continue
            elif ROUTE_LABEL in (item["metadata"].get("labels") or {}):
                continue
            owned.append(item)
        return owned

    def _patch(self, kind: tuple[str, str, str], name: str, body: dict) -> dict:
        return self._cluster.patch_namespaced_custom_object(*kind[:2], self.namespace, kind[2], name, body)

    def _heartbeat(self, claim: str, binding: _Binding | None) -> None:
        """Mark the claim as held now, and move its deletion deadline to ``max_idle`` from now.

        The deadline (``spec.lifecycle.shutdownTime``, policy Delete) is enforced by the controller,
        so a claim no Hermes process holds any more is deleted even if no Hermes process ever runs
        again; one in use never reaches it. The SDK sets it only on create, never on adoption. With
        ``max_idle`` 0 the claim gets no deadline, and one it has is removed.
        """
        now = datetime.now(timezone.utc)
        lifecycle = None   # merge patch: null removes it
        if self.settings.max_idle:
            deadline = now + timedelta(seconds=self.settings.max_idle)
            lifecycle = {"shutdownTime": _stamp(deadline), "shutdownPolicy": "Delete"}

        def patch(meta: dict[str, str]) -> None:
            self._patch(CLAIMS, claim, {"metadata": {**meta, "annotations": {HEARTBEAT: _stamp(now)}},
                                        "spec": {"lifecycle": lifecycle}})

        if binding:
            self._write_claim(binding, patch)
        else:
            patch({})  # legacy: no binding, no retry

    def _delete(self, binding: _Binding) -> None:
        # SDK delete_sandbox is name-only and swallows errors.
        def delete(meta: dict[str, str]) -> None:
            self._cluster.delete_namespaced_custom_object(
                *CLAIMS[:2], self.namespace, CLAIMS[2], binding.claim, body={"preconditions": meta})

        self._write_claim(binding, delete)

    def _write_claim(self, binding: _Binding, write: Callable[[dict[str, str]], None]) -> None:
        # Controller status updates race both the first heartbeat and deletion after suspension.
        # Pin the original binding (even across LIST -> DELETE), not its resourceVersion.
        retries = 3
        for attempt in range(retries + 1):
            obj, _ = self._read(binding)
            meta = _preconditions(obj["metadata"])
            try:
                write(meta)
                return
            except Exception as e:
                if getattr(e, "status", None) != 409 or attempt == retries:
                    raise
                time.sleep(0.01 * 2**attempt)

    def _set_operating_mode(self, sandbox_name: str, mode: str, binding: _Binding | None,
                            *, listed: dict | None = None) -> dict | None:
        """Return the patched generation's object, or None if already in that mode or gone."""
        if binding:
            claim, sandbox = self._read(binding)
            if listed and _preconditions(listed) != _preconditions(claim["metadata"]):
                return None   # a heartbeat or other update since the orphan scan
            if not sandbox or sandbox_name != binding.sandbox:
                raise PermissionError("sandbox binding changed")
            meta = _preconditions(sandbox["metadata"])
        else:
            try:
                sandbox = self._get(SANDBOXES, sandbox_name)
            except Exception as e:
                if _is_not_found(e):
                    return None
                raise
            meta = {"uid": sandbox["metadata"]["uid"]}
        if (sandbox.get("spec") or {}).get("operatingMode", "Running") == mode:
            return None
        return self._patch(SANDBOXES, sandbox_name, {"metadata": meta, "spec": {"operatingMode": mode}})

    def _wait_running(self, sandbox: Any, binding: _Binding, resource: dict) -> None:
        # SDK resume() may issue its own UID-only patch. Wait without another write.
        sandbox.connector.close()
        sandbox.k8s_helper.wait_for_sandbox_ready(
            binding.sandbox, self.namespace, self.settings.resume_timeout,
            min_generation=resource["metadata"]["generation"])
        _, current = self._read(binding)
        if (current.get("spec") or {}).get("operatingMode", "Running") != "Running":
            raise PermissionError("sandbox was suspended during resume")

    def _binding(self, obj: dict, expected: dict | None = None) -> tuple[_Binding, dict | None]:
        self._check_route(obj, expected or {**MANAGED_BY, ROUTE_LABEL: self._route})
        meta = obj["metadata"]
        name = ((obj.get("status") or {}).get("sandbox") or {}).get("name")
        sandbox = None
        uid = None
        if name:
            sandbox = self._get(SANDBOXES, name)
            identity = sandbox["metadata"]
            uid = _preconditions(identity)["uid"]
            if (identity.get("deletionTimestamp") or identity.get("name") != name
                    or not any(ref.get("kind") == "SandboxClaim" and ref.get("uid") == meta["uid"]
                               and ref.get("name") == meta["name"]
                               for ref in identity.get("ownerReferences") or [])):
                raise PermissionError("sandbox is not owned by the claim")
        return _Binding(meta["name"], meta["uid"], meta["labels"].get(SESSION_LABEL), name, uid), sandbox

    def _read(self, binding: _Binding) -> tuple[dict, dict | None]:
        obj = self._get(CLAIMS, binding.claim)
        current, sandbox = self._binding(obj)
        if current != binding:
            raise PermissionError("sandbox binding changed")
        return obj, sandbox

    def _check_route(self, obj: dict, expected: dict[str, str]) -> None:
        meta = obj.get("metadata") or {}
        _preconditions(meta)
        actual = meta.get("labels") or {}
        pool = ((obj.get("spec") or {}).get("warmPoolRef") or {}).get("name")
        if (meta.get("deletionTimestamp") or pool != self.settings.warmpool
                or not expected.items() <= actual.items()):
            raise PermissionError("refusing a terminating or mismatched sandbox claim")

    def _resume(self, claim: str, expected: dict[str, str]) -> tuple[dict | None, _Binding | None]:
        """Start a suspended sandbox before adoption, pinning existing identities in policy mode."""
        try:
            obj = self._get(CLAIMS, claim)
        except Exception as e:
            if self._route:
                if not _is_not_found(e):
                    raise
                self._check_held(claim, None)
            if not _is_not_found(e):
                logger.warning("k8s_agent_sandbox: reading claim %s failed: %s", claim, e)
            return None, None
        binding = self._binding(obj, expected)[0] if self._route else None
        if binding:
            self._check_held(claim, binding)
        sandbox_name = binding.sandbox if binding else _claim_sandbox_name(obj)
        if sandbox_name:
            try:
                self._heartbeat(claim, binding)
                return self._set_operating_mode(sandbox_name, "Running", binding), binding
            except Exception as e:
                if binding:
                    raise
                logger.warning("k8s_agent_sandbox: resuming %s failed: %s", sandbox_name, e)
        return None, binding


class _Hold:
    """Shared cleanup state. Never point back at the Lease or its environment."""

    def __init__(self, pool: Sandboxes, slot: Slot, claim: str, persistent: bool):
        self.pool = pool
        self.slot = slot
        self.claim = claim
        self.persistent = persistent
        self.binding: _Binding | None = None
        self.sandbox: Any = None
        self.environment_owned = False
        self.permit_released = False

    @property
    def held(self) -> bool:
        return self.sandbox is not None

    def abandon(self) -> None:
        # Cyclic GC clears weakrefs before BaseEnvironment.__del__ can stop processes.
        # Only an unattached Lease needs its own cleanup worker.
        if not self.environment_owned and not self.permit_released:
            threading.Thread(target=self.release, daemon=True, name="agent-sandbox-cleanup").start()

    def release(self, *, deleted: bool = False, environment_done: bool = False) -> None:
        with self.slot.lock:
            if self.permit_released:
                return
            # Session deletion can invalidate the handle before or during process teardown.
            # In that case the environment still owes cleanup of its local bridge clients.
            return_permit = not self.environment_owned or environment_done
            self.permit_released = return_permit
            sandbox, self.sandbox = self.sandbox, None
            try:
                if sandbox is not None:
                    self.pool._release(self, sandbox, deleted)
            finally:
                if return_permit:
                    self.pool._admission.release(self.claim)


class Lease:
    """One environment's hold on its task's sandbox, from ``Sandboxes.acquire()`` to ``release()``.

    Holds no reference to the environment, and nothing in ``Sandboxes`` holds the Lease strongly:
    if Hermes drops the environment, the Lease goes with it and its claim stops being heartbeated.
    """

    def __init__(self, hold: _Hold, files: Files):
        self._hold = hold
        self._pool = hold.pool
        self.claim = hold.claim
        self.persistent = hold.persistent
        self.binding = hold.binding
        self._files = files
        self._ready_lock = hold.slot.lock
        if self._pool._admission.limit:
            # The callback also keeps the hold visible in the pool's WeakSet through cyclic GC.
            weakref.finalize(self, hold.abandon).atexit = False

    def attach_environment(self) -> None:
        """Transfer cleanup to Hermes, including its possibly deferred __del__ worker."""
        with self._ready_lock:
            if not self.held:
                raise Released(self.claim)
            self._hold.environment_owned = True

    @property
    def held(self) -> bool:
        return self._hold.held

    def _held(self) -> Any:
        sandbox = self._hold.sandbox
        if sandbox is None or not sandbox.is_active:
            raise Released(self.claim)
        if self.binding:
            if sandbox.sandbox_id != self.binding.sandbox or sandbox.claim_name != self.claim:
                raise PermissionError("sandbox handle changed")
            self._pool._read(self.binding)
        return sandbox

    def ready(self) -> None:
        """Make the sandbox ready for a command: Hermes's files present (one sandboxd exec when
        they are), and running again if it was suspended under this lease (another process's
        sweep or cleanup), with the files copied into the new pod.

        In policy mode binding, resume and file preparation failures block use. Legacy sync failures are
        logged and left to the command to report. Raises ``Released`` after ``release()``.
        """
        with self._ready_lock:
            sandbox = self._held()
            try:
                self._files.ensure(sandbox)
                return
            except Exception as e:
                error = e
            if self.binding:
                _, current = self._pool._read(self.binding)
                if (current.get("spec") or {}).get("operatingMode") == "Suspended":
                    self._pool._heartbeat(self.claim, self.binding)
                    resumed = self._pool._set_operating_mode(sandbox.sandbox_id, "Running", self.binding)
                    self._pool._wait_running(sandbox, self.binding, resumed or current)
                    self._files.ensure(self._held(), fresh=True)
                    return
                # A running pod may still contain stale credentials, even with sync enabled.
                raise error
            try:
                if not sandbox.is_suspended():
                    logger.warning("k8s_agent_sandbox: file sync for %s failed: %s", self.claim, error)
                    return
                logger.info("k8s_agent_sandbox: %s was suspended while in use, resuming", self.claim)
                self._pool._heartbeat(self.claim, None)   # before resuming: no sweep suspends it again
                sandbox.resume(timeout=self._pool.settings.resume_timeout)
                self._files.ensure(sandbox, fresh=True)
            except Exception as e:
                logger.warning("k8s_agent_sandbox: resuming %s failed: %s", self.claim, e)

    def start(self, command: str, *, timeout: float) -> Any:
        """Start ``command`` (one string, run by sandboxd's ``/bin/sh -c``) and return its process
        handle once sandboxd reports the start, waiting up to ``timeout`` for that: ``events()``
        yields its output and exit events, ``close()`` cancels the stream, which kills the
        command's process tree.

        Doesn't call ``ready()``: Hermes's ``_before_execute()`` does, before its command timeout
        starts, so a resume doesn't count against it. Raises ``Released`` after ``release()``, and
        what sandboxd raises.
        """
        return self._held().commands.start(command, timeout=timeout)

    def stream_target(self) -> str:
        """``ready()``, then sandboxd's gRPC address (``host:port``) for a stream client such as
        stdio_bridge.py, resolved now (in pod-IP mode a resumed pod has a new one). Raises
        ``Released`` after ``release()``, and when the address can't be resolved."""
        self.ready()
        connector = self._held().connector
        connector.connect()
        target = connector.strategy.grpc_target
        if not target:
            raise RuntimeError(f"no gRPC address for {self.claim}")
        return target

    def release(self, *, environment_done: bool = False) -> None:
        """Let go of the sandbox: suspend it (persistent; unless K8S_AGENT_SANDBOX_SUSPEND_IDLE=false),
        delete the claim (not persistent), or leave it to another lease here on the same claim.
        An attached environment passes environment_done after stopping its processes.
        Idempotent, any thread; never raises (failures are logged, the sweep or the claim's
        deadline catch up)."""
        self._hold.release(environment_done=environment_done)