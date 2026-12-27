"""Policy mode is opt-in. Test routing without importing Hermes or talking to a cluster."""

import json

import pytest
from hermes_plugins.k8s_agent_sandbox.settings import Settings


@pytest.fixture
def routes(tmp_path, monkeypatch):
    path = tmp_path / "profiles.json"
    path.write_text(json.dumps({
        "reports": {"namespace": "report-jobs", "warmpool": "light", "max_active": 2},
        "build": {"namespace": "build-jobs", "warmpool": "large", "max_active": 1,
                  "queue_timeout": 8, "sync_files": True},
    }))
    monkeypatch.setenv("K8S_AGENT_SANDBOX_PROFILES", str(path))
    return path


def test_profile_settings_override_only_their_route(routes, monkeypatch):
    monkeypatch.setenv("K8S_AGENT_SANDBOX_NAMESPACE", "legacy")
    monkeypatch.setenv("K8S_AGENT_SANDBOX_MAX_IDLE", "7200")
    profiles = Settings.profiles()
    assert set(profiles) == {"reports", "build"}
    assert profiles["reports"] == Settings(profile="reports", namespace="report-jobs", warmpool="light",
                                            max_active=2, max_idle=7200, sync_files=False)
    assert profiles["build"].sync_files and profiles["build"].queue_timeout == 8
    assert Settings.from_env().namespace == "legacy"


def test_unset_and_missing_file_are_not_equivalent(routes, monkeypatch):
    routes.unlink()
    with pytest.raises(FileNotFoundError):
        Settings.profiles()
    monkeypatch.delenv("K8S_AGENT_SANDBOX_PROFILES")
    assert Settings.profiles() is None


@pytest.mark.parametrize("edit", [
    {"namespace": "../bad"}, {"warmpool": "BAD"}, {"max_active": 0}, {"max_active": True},
    {"queue_timeout": -1}, {"queue_timeout": 5000}, {"sync_files": "true"}, {"sync_file": True},
])
def test_invalid_entry_invalidates_the_whole_file(routes, edit):
    raw = json.loads(routes.read_text())
    raw["reports"].update(edit)
    routes.write_text(json.dumps(raw))
    with pytest.raises(ValueError):
        Settings.profiles()


@pytest.mark.parametrize("content", ['{}', '[]', '{"reports": null}', '{"a": {}, "a": {}}',
                                     '{"*": {}}', '{"reports": {"namespace": "default"}}'])
def test_malformed_or_incomplete_policy(routes, content):
    routes.write_text(content)
    with pytest.raises(ValueError):
        Settings.profiles()


@pytest.fixture
def backend(routes):
    from fakes import FakeCluster, FakeSdk
    from hermes_plugins.k8s_agent_sandbox.files import HermesFiles
    from hermes_plugins.k8s_agent_sandbox.sandboxes import Sandboxes

    cluster = FakeCluster()
    sdk = FakeSdk(cluster)

    def pool(name="reports", **overrides):
        from dataclasses import replace
        cfg = replace(Settings.profiles()[name], **overrides)
        return Sandboxes(cluster, sdk, cfg, files=lambda: HermesFiles(list), interval=0)

    return cluster, sdk, pool


@pytest.fixture
def sdk_backend(routes):
    """Exercise the pinned SDK's real registry, handles and close path without a cluster."""
    from types import SimpleNamespace

    from fakes import FakeCluster
    from hermes_plugins.k8s_agent_sandbox.sandboxes import Sandboxes
    from k8s_agent_sandbox import SandboxClient, SandboxdInClusterConnectionConfig
    from kubernetes.client import ApiClient, ApiException

    class Cluster(FakeCluster):
        def create_namespaced_custom_object(self, group, version, namespace, plural, body):
            name = body["metadata"]["name"]
            if self.claim(name):
                error = ApiException(status=409)
                error.body = '{"reason":"AlreadyExists"}'
                raise error
            self.add_claim(name, labels=body["metadata"]["labels"])
            claim = self.claim(name)
            claim["spec"] = body["spec"]
            claim["status"]["conditions"] = [{"type": "Ready", "status": "True"}]
            return claim

    cluster = Cluster()
    cfg = Settings.profiles()["reports"]
    with ApiClient() as api:
        sdk = SandboxClient(api_client=api, connection_config=SandboxdInClusterConnectionConfig(mode=cfg.connection))
        sdk.k8s_helper.custom_objects_api = cluster
        manager = Sandboxes(cluster, sdk, cfg, files=lambda: SimpleNamespace(ensure=lambda sandbox: None), interval=0)
        yield cluster, sdk, manager


def test_ephemeral_claims_do_not_accumulate_sdk_handles(sdk_backend):
    cluster, sdk, manager = sdk_backend
    for index in range(32):
        lease = manager.acquire(f"job-{index}", persistent=False)
        lease.release()
        assert cluster.claim(lease.claim) is None
    # list_active_sandboxes() would itself prune closed handles, masking the leak.
    assert not sdk._active_connection_sandboxes
    assert not sdk._explicit_claims


@pytest.mark.parametrize("delete_held", [True, False])
def test_sdk_handle_lives_until_last_hold_not_until_claim_deletion(sdk_backend, delete_held):
    cluster, sdk, manager = sdk_backend
    first = manager.acquire("session:web:a", persistent=True)
    second = manager.acquire("session:web:a", persistent=True)
    key = (manager.namespace, first.claim)
    handle = sdk._active_connection_sandboxes[key]
    first.release()
    assert handle.is_active and sdk._active_connection_sandboxes[key] is handle
    if not delete_held:
        second.release()
        assert cluster.mode_of(first.claim) == "Suspended"
        assert not sdk._active_connection_sandboxes and not sdk._explicit_claims
    assert manager.delete_session("a") == [first.claim]
    assert not handle.is_active and not second.held
    assert not sdk._active_connection_sandboxes and not sdk._explicit_claims


def test_failed_sdk_create_does_not_accumulate_names_or_forget_shared_handle(sdk_backend, monkeypatch):
    _, sdk, manager = sdk_backend
    lease = manager.acquire("shared", persistent=True)
    key = (manager.namespace, lease.claim)
    handle = sdk._active_connection_sandboxes[key]

    def timeout(*args, **kwargs):
        raise TimeoutError("not Ready")

    monkeypatch.setattr(sdk.k8s_helper, "wait_for_claim_ready", timeout)
    for task in ("shared", "new"):
        with pytest.raises(TimeoutError, match="not Ready"):
            manager.acquire(task, persistent=False)
    assert sdk._active_connection_sandboxes == {key: handle} and handle.is_active
    assert sdk._explicit_claims == {key}
    lease.release()


@pytest.mark.parametrize("persistent", [True, False])
def test_rejected_adoption_retires_new_sdk_handle_while_old_lease_is_held(sdk_backend, monkeypatch, persistent):
    from unittest.mock import Mock

    from fakes import SANDBOX_GROUP, SANDBOXES

    cluster, sdk, manager = sdk_backend
    first = manager.acquire("shared", persistent=persistent)
    key = (manager.namespace, first.claim)
    old = sdk._active_connection_sandboxes[key]
    create = sdk.create_sandbox
    delete = Mock(wraps=cluster.delete_namespaced_custom_object)
    patch = Mock(wraps=cluster.patch_namespaced_custom_object)
    adopted = []

    def replace_before_adoption(**kwargs):
        # After _resume, a new claim with the same name binds a different warm-pool sandbox.
        previous = cluster.claim(first.claim)
        cluster.add_claim(first.claim, labels=previous["metadata"]["labels"])
        claim = cluster.claim(first.claim)
        claim["spec"] = previous["spec"]
        claim["status"]["conditions"] = previous["status"]["conditions"]
        sandbox = cluster.objects.pop((SANDBOX_GROUP, SANDBOXES, old.sandbox_id))
        sandbox["metadata"]["name"] = claim["status"]["sandbox"]["name"] = "replacement"
        cluster.objects[SANDBOX_GROUP, SANDBOXES, "replacement"] = sandbox
        monkeypatch.setattr(cluster, "delete_namespaced_custom_object", delete)
        monkeypatch.setattr(cluster, "patch_namespaced_custom_object", patch)
        adopted.append(create(**kwargs))
        return adopted[0]

    monkeypatch.setattr(sdk, "create_sandbox", replace_before_adoption)
    try:
        with pytest.raises(PermissionError, match="binding changed during acquisition"):
            manager.acquire("shared", persistent=persistent)
        assert first.held and not old.is_active and adopted[0] is not old
        assert not adopted[0].is_active
        assert key not in sdk._active_connection_sandboxes and key not in sdk._explicit_claims
    finally:
        first.release()
    delete.assert_not_called()
    patch.assert_not_called()
    assert cluster.mode_of(first.claim) == "Running"


def test_releasing_old_handle_does_not_prune_replacement_or_foreign_handle(sdk_backend):
    _, sdk, manager = sdk_backend
    lease = manager.acquire("session:web:a", persistent=True)
    key = (manager.namespace, lease.claim)
    sdk._active_connection_sandboxes[key].close_connection()
    replacement = sdk.create_sandbox(manager.settings.warmpool, manager.namespace,
                                     claim_name=lease.claim, adopt_existing=True)
    foreign = sdk.create_sandbox(manager.settings.warmpool, manager.namespace, claim_name="other")
    foreign.close_connection()
    lease.release()
    assert replacement.is_active
    assert sdk._active_connection_sandboxes == {key: replacement, (manager.namespace, "other"): foreign}
    assert sdk._explicit_claims == set(sdk._active_connection_sandboxes)
    replacement.close_connection()


def test_lease_budget_counts_distinct_claims_and_rejects_before_sdk(backend):
    _, sdk, pool = backend
    manager = pool(max_active=1)
    first = manager.acquire("a", persistent=True)
    second = manager.acquire("a", persistent=True)
    first.release()
    first.release()
    with pytest.raises(TimeoutError, match="capacity"):
        manager.acquire("b", persistent=True)
    assert len(sdk.created) == 2
    second.release()
    manager.acquire("b", persistent=True).release()


def test_failed_acquisition_and_collected_lease_return_capacity(backend, monkeypatch):
    import gc
    _, sdk, pool = backend
    manager = pool(max_active=1)
    with monkeypatch.context() as m:
        def offline(**kwargs):
            raise ConnectionError("offline")
        m.setattr(sdk, "create_sandbox", offline)
        with pytest.raises(ConnectionError, match="offline"):
            manager.acquire("a", persistent=True)
    abandoned = manager.acquire("b", persistent=True)
    handle = sdk.handle(abandoned.claim)
    del abandoned
    gc.collect()
    # Abandonment hands cleanup to a daemon, so wait for the actual permit return.
    gate = manager._admission
    with gate._changed:
        assert gate._changed.wait_for(lambda: not gate._slots, timeout=2)
    assert handle.closed
    manager.acquire("c", persistent=False).release()


def test_waiting_claim_wakes_when_cleanup_finishes(backend):
    from concurrent.futures import ThreadPoolExecutor, TimeoutError
    _, _, pool = backend
    manager = pool(max_active=1, queue_timeout=2)
    lease = manager.acquire("a", persistent=True)
    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(manager.acquire, "b", persistent=True)
        try:
            with pytest.raises(TimeoutError):
                pending.result(timeout=0.05)
        finally:
            lease.release()
        pending.result(timeout=1).release()


def test_same_session_in_two_profiles_has_isolated_claims_and_cleanup(backend):
    cluster, sdk, pool = backend
    a, b = pool(), pool("build", queue_timeout=0)
    task = "session:desktop:confidential"
    first = a.acquire(task, persistent=True)
    second = b.acquire(task, persistent=True)
    assert first.claim != second.claim and "confidential" not in first.claim
    assert [item["warmpool"] for item in sdk.created] == ["light", "large"]
    assert a.delete_session("confidential") == [first.claim]
    assert cluster.mode_of(second.claim) == "Running"
    first.release()
    second.release()


def test_multiplexed_session_deletion_skips_foreign_claims(backend):
    cluster, _, pool = backend
    a, b = pool(), pool("build", queue_timeout=0)
    first = a.acquire("profile:reports:session:web:sid", persistent=True)
    first.release()
    assert b.delete_session("sid") == []
    assert cluster.claim(first.claim)
    assert a.delete_session("sid") == [first.claim]


def test_wrong_owner_is_rejected_before_resume(backend):
    cluster, sdk, pool = backend
    a = pool()
    first = a.acquire("session:web:abc", persistent=True)
    first.release()
    cluster.claim(first.claim)["metadata"]["labels"] = {}
    with pytest.raises(PermissionError):
        a.acquire("session:web:abc", persistent=True)
    assert cluster.mode_of(first.claim) == "Suspended" and len(sdk.created) == 1


def test_adoption_is_rechecked_before_sync(backend, monkeypatch):
    cluster, sdk, pool = backend
    create = sdk.create_sandbox

    def replaced(**kwargs):
        handle = create(**kwargs)
        cluster.claim(kwargs["claim_name"])["metadata"]["labels"] = {}
        return handle

    monkeypatch.setattr(sdk, "create_sandbox", replaced)
    with pytest.raises(PermissionError):
        pool().acquire("x", persistent=True)
    assert cluster.pod_of(sdk.created[0]["claim_name"]) == {}
    assert not sdk._active_connection_sandboxes and not sdk._explicit_claims


def test_sweep_only_owns_the_active_route(backend):
    cluster, _, pool = backend
    a = pool(suspend_idle=False)
    first = a.acquire("session:web:abc", persistent=True)
    first.release()
    assert pool("build").sweep(now=4_000_000_000) == 0
    assert cluster.mode_of(first.claim) == "Running"
    assert a.sweep(now=4_000_000_000) == 1


def test_matching_labels_do_not_authorize_another_pool(backend):
    cluster, _, pool = backend
    manager = pool(suspend_idle=False)
    lease = manager.acquire("session:web:a", persistent=True)
    lease.release()
    cluster.claim(lease.claim)["spec"]["warmPoolRef"]["name"] = "other"
    assert manager.sweep(now=4_000_000_000) == 0
    assert manager.delete_session("a") == []
    assert cluster.mode_of(lease.claim) == "Running"


@pytest.mark.parametrize("change", ["claim", "sandbox", "pool", "owner", "binding"])
@pytest.mark.parametrize("persistent", [True, False])
def test_changed_binding_blocks_sync_and_cleanup(backend, change, persistent):
    cluster, sdk, pool = backend
    manager = pool()
    lease = manager.acquire("session:web:a", persistent=persistent)
    claim = cluster.claim(lease.claim)
    sandbox = cluster.sandbox_of(lease.claim)
    handle = sdk.handle(lease.claim)
    before = list(handle.ran)
    if change == "claim":
        claim["metadata"]["uid"] = "replacement"
    elif change == "sandbox":
        sandbox["metadata"]["uid"] = "replacement"
    elif change == "pool":
        claim["spec"]["warmPoolRef"]["name"] = "other"
    elif change == "owner":
        claim["metadata"]["labels"] = {}
    else:
        cluster.add_claim("other")
        claim["status"]["sandbox"]["name"] = "sb-other"
    try:
        with pytest.raises(PermissionError):
            lease.ready()
        assert handle.ran == before
    finally:
        lease.release()
    assert handle.closed and cluster.claim(lease.claim) is claim
    assert not sdk._active_connection_sandboxes and not sdk._explicit_claims
    assert sandbox["spec"]["operatingMode"] == cluster.mode_of(lease.claim) == "Running"


def _update_status(claim):
    # The controller can reconcile readiness without changing the binding.
    meta = claim["metadata"]
    meta["resourceVersion"] = str(int(meta["resourceVersion"]) + 1)
    claim["status"]["ready"] = not claim["status"].get("ready", False)


def test_initial_heartbeat_retries_controller_conflict(backend, monkeypatch):
    from hermes_plugins.k8s_agent_sandbox.sandboxes import HEARTBEAT

    cluster, _, pool = backend
    patch = cluster.patch_namespaced_custom_object
    attempts = []

    def race(group, version, namespace, plural, name, body):
        if plural == "sandboxclaims":
            meta = body["metadata"]
            attempts.append((meta["uid"], meta["resourceVersion"]))
            if len(attempts) == 1:
                _update_status(cluster.claim(name))
        return patch(group, version, namespace, plural, name, body)

    monkeypatch.setattr(cluster, "patch_namespaced_custom_object", race)
    lease = pool().acquire("session:web:a", persistent=True)
    try:
        claim = cluster.claim(lease.claim)
        assert HEARTBEAT in claim["metadata"]["annotations"]
        assert attempts == [(lease.binding.uid, "1"), (lease.binding.uid, "2")]
    finally:
        lease.release()


def test_delete_after_suspend_uses_fresh_version_and_retries_controller_conflict(backend, monkeypatch):
    cluster, sdk, pool = backend
    manager = pool()
    lease = manager.acquire("session:web:a", persistent=True)
    lease.release()
    assert cluster.mode_of(lease.claim) == "Suspended"
    claim = cluster.claim(lease.claim)
    listing = cluster.list_namespaced_custom_object
    delete = cluster.delete_namespaced_custom_object
    attempts = []

    def stale_list(*args, **kwargs):
        result = listing(*args, **kwargs)
        _update_status(claim)
        return result

    def race(*args, **kwargs):
        attempts.append(kwargs["body"]["preconditions"])
        if len(attempts) == 1:
            _update_status(claim)
        return delete(*args, **kwargs)

    monkeypatch.setattr(cluster, "list_namespaced_custom_object", stale_list)
    monkeypatch.setattr(cluster, "delete_namespaced_custom_object", race)
    assert manager.delete_session("a") == [lease.claim]
    assert attempts == [{"uid": lease.binding.uid, "resourceVersion": rv} for rv in ("3", "4")]
    assert cluster.claim(lease.claim) is None and not sdk.deleted


@pytest.mark.parametrize("field", ["uid", "resourceVersion"])
@pytest.mark.parametrize("session", [True, False])
def test_delete_uses_both_preconditions(backend, monkeypatch, field, session):
    cluster, _, pool = backend
    manager = pool()
    lease = manager.acquire("session:web:a", persistent=session)
    delete = cluster.delete_namespaced_custom_object
    attempts = []

    def race(*args, **kwargs):
        attempts.append(kwargs["body"]["preconditions"])
        claim = cluster.claim(lease.claim)
        if field == "resourceVersion":
            _update_status(claim)
        else:
            claim["metadata"]["uid"] = "replacement"
            cluster.sandbox_of(lease.claim)["metadata"]["ownerReferences"][0]["uid"] = "replacement"
        return delete(*args, **kwargs)

    monkeypatch.setattr(cluster, "delete_namespaced_custom_object", race)
    if session:
        assert manager.delete_session("a") == []
    lease.release()
    assert cluster.claim(lease.claim)
    assert len(attempts) == (1 if field == "uid" else 4)


def test_adoption_handle_must_match_claim_binding(backend, monkeypatch):
    cluster, sdk, pool = backend
    create = sdk.create_sandbox
    cluster.add_claim("other")

    def stale(**kwargs):
        handle = create(**kwargs)
        cluster.claim(handle.claim_name)["status"]["sandbox"]["name"] = "sb-other"
        return handle

    monkeypatch.setattr(sdk, "create_sandbox", stale)
    with pytest.raises(PermissionError):
        pool().acquire("x", persistent=True)
    assert not sdk.handle(sdk.created[0]["claim_name"]).ran


def test_upkeep_skips_only_the_session_being_deleted(backend):
    from hermes_plugins.k8s_agent_sandbox.sandboxes import HEARTBEAT

    cluster, _, pool = backend
    manager = pool()
    first = manager.acquire("session:web:a", persistent=True)
    other = manager.acquire("session:web:b", persistent=True)
    pending = cluster.claim(first.claim)["metadata"]["annotations"]
    active = cluster.claim(other.claim)["metadata"]["annotations"]
    pending.clear()
    active.clear()
    try:
        with manager._admission.deleting("a"):
            # One synchronous tick between the deletion barrier and the API request.
            manager._upkeep_loop(iter((manager, None)).__next__, 0)
            assert HEARTBEAT not in pending and HEARTBEAT in active
        manager._upkeep_loop(iter((manager, None)).__next__, 0)
        assert HEARTBEAT in pending
    finally:
        first.release()
        other.release()


def test_session_delete_invalidates_shared_leases_before_returning_capacity(backend):
    from hermes_plugins.k8s_agent_sandbox.sandboxes import Released

    _, sdk, pool = backend
    manager = pool(max_active=1)
    first = manager.acquire("session:web:a", persistent=True)
    second = manager.acquire("session:web:a", persistent=True)
    assert manager.delete_session("a") == [first.claim]
    assert not first.held and not second.held and sdk.handle(first.claim).closed
    with pytest.raises(Released):
        first.ready()
    replacement = manager.acquire("session:web:a", persistent=True)
    first.release()
    second.release()
    replacement.ready()
    replacement.release()


@pytest.mark.parametrize("created", [True, False])
def test_delete_cancels_overlapping_acquisition(backend, monkeypatch, created):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    cluster, sdk, pool = backend
    manager = pool(max_active=1)
    blocked, proceed, deleting = Event(), Event(), Event()
    create = sdk.create_sandbox

    def stalled(**kwargs):
        handle = create(**kwargs) if created else None
        blocked.set()
        assert proceed.wait(3)
        return handle or create(**kwargs)

    monkeypatch.setattr(sdk, "create_sandbox", stalled)
    notify = manager._admission._changed.notify_all

    def notified():
        deleting.set()
        notify()

    with ThreadPoolExecutor(max_workers=2) as executor:
        pending = executor.submit(manager.acquire, "session:web:a", persistent=True)
        assert blocked.wait(1)
        monkeypatch.setattr(manager._admission._changed, "notify_all", notified)
        deletion = executor.submit(manager.delete_session, "a")
        try:
            assert deleting.wait(1)
            assert not deletion.done()
        finally:
            proceed.set()
        with pytest.raises(RuntimeError, match="delet"):
            pending.result(timeout=1)
        deletion.result(timeout=1)
    assert cluster.claim(sdk.created[0]["claim_name"]) is None
    manager.acquire("b", persistent=True).release()


def test_cyclic_gc_keeps_permit_until_cleanup_finishes(backend, monkeypatch):
    import gc
    import weakref
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event, Thread

    cluster, sdk, pool = backend
    manager = pool(max_active=1)
    blocked, proceed, done = Event(), Event(), Event()
    calls = []

    class Environment:
        def __del__(self):
            Thread(target=self.lease.release, daemon=True).start()

    env = Environment()
    env.lease = manager.acquire("a", persistent=True)
    env.cycle = env
    ref = weakref.ref(env.lease)
    name = env.lease.claim
    close = sdk.handle(name).close_connection

    def stalled():
        calls.append(name)
        blocked.set()
        assert proceed.wait(3)
        close()

    monkeypatch.setattr(sdk.handle(name), "close_connection", stalled)
    release = manager._admission.release

    def released(claim):
        release(claim)
        done.set()

    monkeypatch.setattr(manager._admission, "release", released)
    with ThreadPoolExecutor(max_workers=1) as executor:
        del env
        collecting = executor.submit(gc.collect)
        try:
            assert blocked.wait(1)
            assert ref() is None
            with pytest.raises(TimeoutError, match="capacity"):
                manager.acquire("b", persistent=False)
        finally:
            proceed.set()
        collecting.result(timeout=1)
        assert done.wait(1)
    assert calls == [name] and cluster.mode_of(name) == "Suspended"
    manager.acquire("b", persistent=False).release()


def test_second_lease_cannot_resume_replacement_under_first_lease(backend):
    cluster, sdk, pool = backend
    manager = pool()
    first = manager.acquire("session:web:a", persistent=True)
    old = cluster.claim(first.claim)
    cluster.add_claim(first.claim, labels=old["metadata"]["labels"], mode="Suspended")
    cluster.claim(first.claim)["spec"] = old["spec"]
    try:
        with pytest.raises(PermissionError):
            manager.acquire("session:web:a", persistent=True)
        assert manager.delete_session("a") == []
        assert len(sdk.created) == 1
    finally:
        first.release()
    assert cluster.mode_of(first.claim) == "Suspended"


@pytest.mark.parametrize("change", ["replacement", "closed"])
def test_change_during_initial_sync_does_not_return_dead_lease(backend, monkeypatch, change):
    from hermes_plugins.k8s_agent_sandbox.files import HermesFiles
    from hermes_plugins.k8s_agent_sandbox.sandboxes import Released

    cluster, _, pool = backend
    manager = pool(max_active=1)

    def replace(self, sandbox):
        if change == "closed":
            sandbox.close_connection()
        else:
            cluster.claim(sandbox.claim_name)["metadata"]["uid"] = "replacement"

    with monkeypatch.context() as m:
        m.setattr(HermesFiles, "ensure", replace)
        with pytest.raises(Released if change == "closed" else PermissionError):
            manager.acquire("a", persistent=False)
    manager.acquire("b", persistent=False).release()


@pytest.mark.parametrize("target", ["sandboxclaims", "sandboxes"])
@pytest.mark.parametrize("field", ["uid", "resourceVersion"])
def test_policy_resume_patch_checks_both_preconditions(backend, monkeypatch, target, field):
    from fakes import ApiError

    cluster, _, pool = backend
    lease = pool().acquire("a", persistent=True)
    cluster.set_mode(lease.claim, "Suspended")
    patch = cluster.patch_namespaced_custom_object
    attempts = []
    replaced = target == "sandboxclaims" and field == "uid"

    def race(group, version, namespace, plural, name, body):
        if plural == target:
            attempts.append(body["metadata"])
            meta = cluster.objects[(group, plural, name)]["metadata"]
            meta[field] = str(int(meta[field]) + 1) if field == "resourceVersion" else "replacement"
            if replaced:
                cluster.sandbox_of(lease.claim)["metadata"]["ownerReferences"][0]["uid"] = "replacement"
        return patch(group, version, namespace, plural, name, body)

    monkeypatch.setattr(cluster, "patch_namespaced_custom_object", race)
    with pytest.raises(PermissionError if replaced else ApiError, match="binding changed" if replaced else "409"):
        lease.ready()
    assert len(attempts) == (4 if target == "sandboxclaims" and field == "resourceVersion" else 1)
    lease.release()
    assert cluster.mode_of(lease.claim) == "Suspended"


def test_resume_rechecks_ownership_before_fresh_sync(backend, monkeypatch):
    cluster, sdk, pool = backend
    lease = pool().acquire("a", persistent=True)
    handle = sdk.handle(lease.claim)
    cluster.set_mode(lease.claim, "Suspended")
    wait = handle.k8s_helper.wait_for_sandbox_ready

    def changed(*args, **kwargs):
        wait(*args, **kwargs)
        cluster.claim(lease.claim)["metadata"]["labels"] = {}

    monkeypatch.setattr(handle.k8s_helper, "wait_for_sandbox_ready", changed)
    with pytest.raises(PermissionError):
        lease.ready()
    lease.release()
    assert cluster.pod_of(lease.claim) == {}


def test_sweep_rechecks_held_claims_after_listing(backend, monkeypatch):
    cluster, _, pool = backend
    manager = pool()
    listing = cluster.list_namespaced_custom_object
    acquired = []

    def raced(*args, **kwargs):
        acquired.append(manager.acquire("a", persistent=True))
        return listing(*args, **kwargs)

    monkeypatch.setattr(cluster, "list_namespaced_custom_object", raced)
    try:
        assert manager.sweep(now=4_000_000_000) == 0
    finally:
        acquired[0].release()


def test_session_delete_cancels_a_queued_start_without_an_sdk_call(backend, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    _, sdk, pool = backend
    manager = pool(max_active=1, queue_timeout=3)
    lease = manager.acquire("other", persistent=True)
    waiting = Event()
    original = manager._admission._changed.wait

    def wait(timeout):
        waiting.set()
        return original(timeout)

    monkeypatch.setattr(manager._admission._changed, "wait", wait)
    with ThreadPoolExecutor(max_workers=1) as executor:
        queued = executor.submit(manager.acquire, "session:web:a", persistent=True)
        try:
            assert waiting.wait(1)
            assert manager.delete_session("a") == []
            with pytest.raises(RuntimeError, match="delet"):
                queued.result(timeout=1)
        finally:
            lease.release()
    assert len(sdk.created) == 1


def test_interrupt_during_initial_sync_tears_down_once(backend, monkeypatch):
    from hermes_plugins.k8s_agent_sandbox.files import HermesFiles

    cluster, sdk, pool = backend
    manager = pool(max_active=1)

    def interrupt(self, sandbox):
        raise KeyboardInterrupt

    with monkeypatch.context() as m:
        m.setattr(HermesFiles, "ensure", interrupt)
        with pytest.raises(KeyboardInterrupt):
            manager.acquire("a", persistent=False)
    name = sdk.created[0]["claim_name"]
    assert sdk.handle(name).closed and cluster.claim(name) is None
    manager.acquire("b", persistent=False).release()


@pytest.fixture
def routed_plugin(routes, monkeypatch):
    import hermes_plugins.k8s_agent_sandbox as plugin
    from fakes import FakeCluster, FakeSdk
    from hermes_plugins.k8s_agent_sandbox.sandboxes import Sandboxes

    cluster = FakeCluster()
    sdk = FakeSdk(cluster)
    active = ["reports"]
    plugin._unload()
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    monkeypatch.setattr(plugin, "_current_profile", lambda: active[0])
    monkeypatch.setattr(plugin, "_new_pool", lambda settings: Sandboxes(
        cluster, sdk, settings, files=plugin._files_for(settings), interval=0))
    yield plugin, active, cluster, sdk
    plugin._unload()


def test_provider_denies_unlisted_profiles_without_falling_back_or_using_sdk(routed_plugin):
    plugin, active, _, sdk = routed_plugin
    provider = plugin.AgentSandboxProvider()
    for name in [None, "custom", "default", "missing"]:
        active[0] = name
        with pytest.raises(PermissionError):
            provider.create_environment(cwd="", timeout=5, task_id="session:web:a")
    assert not sdk.created


def test_provider_uses_bound_profile_and_only_syncs_by_opt_in(routed_plugin, monkeypatch):
    from hermes_plugins.k8s_agent_sandbox import files
    plugin, active, cluster, sdk = routed_plugin
    reads = []
    monkeypatch.setattr(files, "iter_sync_files", lambda root: reads.append(root) or [])
    provider = plugin.AgentSandboxProvider()
    with pytest.raises(PermissionError):
        provider.create_environment(cwd="", timeout=5, task_id="profile:build:session:web:a")
    first = provider.create_environment(cwd="", timeout=5, task_id="session:web:a")
    assert not reads and sdk.created[-1]["namespace"] == "report-jobs"
    active[0] = "build"
    second = provider.create_environment(cwd="", timeout=5, task_id="session:web:a")
    assert reads and sdk.created[-1]["namespace"] == "build-jobs"
    active[0] = "reports"
    plugin._on_session_delete(session_id="a")
    assert not sdk.deleted   # no unguarded SDK deletion in policy mode
    assert cluster.claim(first._lease.claim) is None and cluster.claim(second._lease.claim)
    first.cleanup()
    second.cleanup()


def test_bad_configuration_does_not_reuse_legacy_namespace(routes, routed_plugin):
    plugin, _, _, sdk = routed_plugin
    routes.write_text("{}")
    with pytest.raises(ValueError):
        plugin._sandboxes()
    assert not sdk.created


def test_reload_drops_cached_routes_but_preserves_a_held_environment(routes, routed_plugin):
    plugin, _, _, _ = routed_plugin
    manager = plugin._sandboxes()
    first = manager.acquire("a", persistent=True)
    routes.write_text(json.dumps({"build": {"namespace": "build-jobs", "warmpool": "light", "max_active": 1}}))
    assert plugin._sandboxes() is manager
    plugin._unload()
    with pytest.raises(PermissionError):
        plugin._sandboxes()
    assert first.held
    first.release()


def test_session_with_probe_in_name_keeps_its_volume(routed_plugin):
    plugin, _, cluster, _ = routed_plugin
    env = plugin.AgentSandboxProvider().create_environment(cwd="", timeout=5, task_id="session:cli:probe-run")
    env.cleanup()
    assert cluster.claim(env._lease.claim)


def test_timeout_does_not_consume_next_permit(backend):
    _, _, pool = backend
    manager = pool(max_active=1, queue_timeout=1)
    held = manager.acquire("a", persistent=True)
    with pytest.raises(TimeoutError, match="capacity"):
        manager.acquire("b", persistent=True)
    held.release()
    manager.acquire("c", persistent=True).release()


def test_read_denial_does_not_attempt_adoption_or_leak_capacity(backend, monkeypatch):
    _, sdk, pool = backend
    manager = pool(max_active=1)
    with monkeypatch.context() as m:
        def denied(*args):
            raise PermissionError("RBAC denied")
        m.setattr(manager, "_get", denied)
        with pytest.raises(PermissionError, match="RBAC denied"):
            manager.acquire("a", persistent=False)
    assert not sdk.created
    manager.acquire("b", persistent=False).release()


def test_new_claims_wait_in_arrival_order(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from hermes_plugins.k8s_agent_sandbox.admission import Admission

    gate = Admission(1, 3, "test")
    gate.reserve("held")
    # Observe actual condition waits, not thread submission order or arbitrary sleeps.
    waiting = Event()
    original = gate._changed.wait

    def wait(timeout):
        waiting.set()
        return original(timeout)

    monkeypatch.setattr(gate._changed, "wait", wait)
    order = []

    def use(name):
        gate.reserve(name)
        order.append(name)
        gate.release(name)

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(use, "first")
        assert waiting.wait(1)
        waiting.clear()
        second = executor.submit(use, "second")
        assert waiting.wait(1)
        gate.release("held")
        first.result(timeout=2)
        second.result(timeout=2)
    assert order == ["first", "second"]
