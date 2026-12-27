"""File handlers against a fake sandbox pod (tests/fakes.py): what ends up in /root/.hermes."""

import subprocess

import pytest
from fakes import FakeCluster, FakeSandbox, FakeSdk, Result, Unreachable
from hermes_plugins.k8s_agent_sandbox import _files_for, files  # loaded by conftest.py
from hermes_plugins.k8s_agent_sandbox.sandboxes import Sandboxes
from hermes_plugins.k8s_agent_sandbox.settings import Settings
from terminal_backends.file_sync import SyncEntry  # conftest.py's stand-in

A, B = "/root/.hermes/skills/a.md", "/root/.hermes/b.json"


@pytest.fixture
def cluster():
    return FakeCluster()


@pytest.fixture
def sandbox(cluster):
    return FakeSdk(cluster).create_sandbox(
        warmpool="hermes-backend", namespace="ns", claim_name="c", labels={}, adopt_existing=True,
        shutdown_after_seconds=60, sandbox_ready_timeout=60)


@pytest.fixture
def host(tmp_path):
    """The host's Hermes files: {remote_path: host_path}, editable by the test."""
    mapping = {}
    for remote, text in ((A, "a"), (B, "b")):
        path = tmp_path / remote.rsplit("/", 1)[1]
        path.write_text(text)
        mapping[remote] = str(path)
    return mapping


@pytest.fixture
def hermes_files(host):
    return files.HermesFiles(lambda: [SyncEntry(h, r) for r, h in host.items()])


def pod(cluster):
    return {k: v for k, v in cluster.pod_of("c").items() if k.startswith("/root/.hermes/")}


def test_disabled_sync_cleans_remote_files_without_host_access(cluster, sandbox, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("disabled sync must not construct FileSyncManager or enumerate host files")

    monkeypatch.setattr(files, "FileSyncManager", forbidden)
    monkeypatch.setattr(files, "iter_sync_files", forbidden)
    handler = _files_for(Settings(profile="reports", sync_files=False))()
    cluster.pod_of("c").update({A: b"old", files.MARKER: b""})
    handler.ensure(sandbox)
    assert pod(cluster) == {}
    cluster.pod_of("c")[B] = b"pod-local"
    handler.ensure(sandbox)
    assert pod(cluster) == {B: b"pod-local"}
    handler.ensure(sandbox, fresh=True)
    assert pod(cluster) == {}


@pytest.mark.parametrize("sync_files", [False, True])
def test_failed_cleanup_blocks_acquisition_and_returns_capacity(cluster, monkeypatch, sync_files):
    monkeypatch.setattr("hermes_plugins.k8s_agent_sandbox._current_profile", lambda: "reports")
    settings = Settings(profile="reports", sync_files=sync_files, max_active=1, suspend_idle=False)
    sdk = FakeSdk(cluster)
    pool = Sandboxes(cluster, sdk, settings, files=_files_for(settings), interval=0)

    def failed_cleanup(self, command, **kwargs):
        self.ran.append(command)
        self._pod()[A] = b"stale"
        return Result(1, stderr="find: Permission denied")

    with monkeypatch.context() as m:
        m.setattr(FakeSandbox, "_run", failed_cleanup)
        with pytest.raises(RuntimeError, match="emptying /root/.hermes failed .*Permission denied"):
            lease = pool.acquire("a", persistent=True)
            lease.start("touch /workspace/unsafe", timeout=1)
    claim = sdk.created[0]["claim_name"]
    assert cluster.pod_of(claim) == {A: b"stale"}
    assert sdk.handle(claim).ran == [files._EMPTY]
    assert sdk.handle(claim).closed
    pool.acquire("b", persistent=True).release()


def test_disabled_sync_failed_resume_cleanup_blocks_commands_until_retry(cluster, monkeypatch):
    settings = Settings(profile="reports", sync_files=False, max_active=1)
    sdk = FakeSdk(cluster)
    pool = Sandboxes(cluster, sdk, settings, files=_files_for(settings), interval=0)
    lease = pool.acquire("a", persistent=True)
    handle = sdk.handle(lease.claim)
    run = handle.commands.run

    def failed_cleanup(command, **kwargs):
        if command == files._EMPTY:
            return Result(1, stderr="find: Permission denied")
        return run(command, **kwargs)

    try:
        cluster.set_mode(lease.claim, "Suspended")
        with monkeypatch.context() as m:
            m.setattr(handle.commands, "run", failed_cleanup)
            with pytest.raises(RuntimeError, match="Permission denied"):
                lease.ready()
            assert cluster.mode_of(lease.claim) == "Running"
            with pytest.raises(RuntimeError, match="Permission denied"):
                lease.stream_target()
        lease.ready()
        assert handle.ran[-1] == files._EMPTY
    finally:
        lease.release()


def test_enabled_sync_blocks_on_failed_marker_cleanup_and_retries(cluster, monkeypatch):
    monkeypatch.setattr("hermes_plugins.k8s_agent_sandbox._current_profile", lambda: "reports")
    settings = Settings(profile="reports", sync_files=True, max_active=1)
    sdk = FakeSdk(cluster)
    pool = Sandboxes(cluster, sdk, settings, files=_files_for(settings), interval=0)
    lease = pool.acquire("a", persistent=True)
    handle = sdk.handle(lease.claim)
    remote = cluster.pod_of(lease.claim)
    del remote[files.MARKER]
    remote[B] = b"stale"

    def fail_probe(command, **kwargs):
        assert command == files._PROBE
        return Result(1, stderr="find: Permission denied")

    try:
        with monkeypatch.context() as m:
            m.setattr(handle.commands, "run", fail_probe)
            with pytest.raises(RuntimeError, match="checking .*Permission denied"):
                lease.ready()
            with pytest.raises(RuntimeError, match="checking .*Permission denied"):
                lease.stream_target()
            assert B in remote
        lease.ready()
        assert B not in remote and files.MARKER in remote
    finally:
        lease.release()


def test_policy_requires_available_sync_when_explicitly_enabled(cluster, monkeypatch):
    monkeypatch.setattr("hermes_plugins.k8s_agent_sandbox._current_profile", lambda: "reports")
    settings = Settings(profile="reports", sync_files=True, max_active=1)
    pool = Sandboxes(cluster, FakeSdk(cluster), settings, files=_files_for(settings), interval=0)
    monkeypatch.setattr(files, "FILE_SYNC_MISSING", "module unavailable")
    with pytest.raises(RuntimeError, match="file_sync"):
        pool.acquire("a", persistent=False)


@pytest.fixture
def local_bridge(monkeypatch, tmp_path_factory, cluster):
    """Run the bridge's remote tar locally, confined to a disposable extraction root."""
    from hermes_plugins.k8s_agent_sandbox import environment

    run = subprocess.run

    def bridge(argv, **kwargs):
        assert argv[2:] == [environment.BRIDGE, "--target", "10.0.0.7:8080", "--",
                            "tar", "xzf", "-", "-C", "/", "--no-same-owner"]
        root = tmp_path_factory.mktemp("pod")
        result = run(["tar", "xzf", "-", "-C", root, "--no-same-owner"], **kwargs)
        remote, = cluster.pods.values()
        remote.update({f"/{p.relative_to(root)}": p.read_bytes() for p in root.rglob("*") if p.is_file()})
        return result

    monkeypatch.setattr(environment, "_bridge_path_args", list)
    monkeypatch.setattr(subprocess, "run", bridge)
    return bridge


def test_policy_never_stages_an_archive_on_a_persistent_claim(cluster, host, monkeypatch, local_bridge):
    def reject_staging(self, path, data):
        pytest.fail("a staged archive could survive failed cleanup on the volume")

    monkeypatch.setattr(FakeSandbox, "_write", reject_staging)
    settings = Settings(profile="reports", sync_files=True, max_active=1, suspend_idle=False)
    sdk = FakeSdk(cluster)

    def handler():
        return files.HermesFiles(lambda: [SyncEntry(h, r) for r, h in host.items()], owner_matches=lambda: True)

    pool = Sandboxes(cluster, sdk, settings, files=handler, interval=0)

    def truncated_stream(argv, **kwargs):
        kwargs["input"] = kwargs["input"][:10]
        return local_bridge(argv, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(subprocess, "run", truncated_stream)
        with pytest.raises(subprocess.CalledProcessError):
            pool.acquire("a", persistent=True)
    claim = sdk.created[0]["claim_name"]
    assert files.MARKER not in cluster.pod_of(claim)
    lease = pool.acquire("a", persistent=True)  # new handler, same persistent claim
    try:
        assert lease.claim == claim
        assert cluster.pod_of(claim) == {A: b"a", B: b"b", files.MARKER: b""}
    finally:
        lease.release()


def test_policy_surfaces_incremental_removal_failure_then_rebuilds(cluster, sandbox, host, monkeypatch, local_bridge):
    handler = files.HermesFiles(lambda: [SyncEntry(h, r) for r, h in host.items()], owner_matches=lambda: True)
    handler.ensure(sandbox)
    del host[B]
    run = sandbox.commands.run

    def deny_removal(command, **kwargs):
        if command.startswith("rm -f "):
            return Result(1, stderr="permission denied")
        return run(command, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(sandbox.commands, "run", deny_removal)
        with pytest.raises(RuntimeError, match="removing"):
            handler.ensure(sandbox)
        assert B in pod(cluster)
    handler.ensure(sandbox)
    assert pod(cluster) == {A: b"a", files.MARKER: b""}


def test_policy_rebuild_refuses_another_profiles_files(cluster, sandbox, monkeypatch):
    import hermes_plugins.k8s_agent_sandbox as plugin

    active = ["reports"]
    monkeypatch.setattr(plugin, "_current_profile", lambda: active[0])
    sync = _files_for(Settings(profile="reports", sync_files=True))()
    sync.ensure(sandbox)
    cluster.pod_of("c").clear()
    active[0] = "other"
    with pytest.raises(PermissionError, match="profile"):
        sync.ensure(sandbox)
    assert not pod(cluster)
    active[0] = "reports"
    sync.ensure(sandbox)
    assert files.MARKER in pod(cluster)


def test_policy_does_not_mark_failed_full_transfer_as_complete(cluster, sandbox, host, monkeypatch, local_bridge):
    handler = files.HermesFiles(lambda: [SyncEntry(h, r) for r, h in host.items()], owner_matches=lambda: True)

    def reject_upload(argv, **kwargs):
        raise OSError("upload failed")

    with monkeypatch.context() as m:
        m.setattr(subprocess, "run", reject_upload)
        with pytest.raises(OSError, match="upload failed"):
            handler.ensure(sandbox)
        assert files.MARKER not in pod(cluster)
    handler.ensure(sandbox)
    assert pod(cluster) == {A: b"a", B: b"b", files.MARKER: b""}


def test_disabled_sync_still_resumes_a_suspended_lease(cluster, monkeypatch):
    monkeypatch.setattr(files, "FILE_SYNC_MISSING", "unavailable")
    settings = Settings(profile="reports", sync_files=False)
    pool = Sandboxes(cluster, FakeSdk(cluster), settings, files=_files_for(settings), interval=0)
    lease = pool.acquire("session:web:a", persistent=True)
    try:
        cluster.set_mode(lease.claim, "Suspended")
        lease.ready()
        assert cluster.mode_of(lease.claim) == "Running"
        assert cluster.pod_of(lease.claim) == {}
    finally:
        lease.release()


def test_first_ensure_replaces_whatever_the_folder_held(cluster, sandbox, hermes_files):
    cluster.pod_of("c")["/root/.hermes/stale"] = b"x"
    hermes_files.ensure(sandbox)
    assert pod(cluster) == {A: b"a", B: b"b", files.MARKER: b""}


def test_files_in_place_cost_one_probe(cluster, sandbox, hermes_files):
    hermes_files.ensure(sandbox)
    before = len(sandbox.ran)
    hermes_files.ensure(sandbox)
    assert len(sandbox.ran) == before + 1


def test_files_removed_on_the_host_go_from_the_sandbox(cluster, sandbox, hermes_files, host):
    hermes_files.ensure(sandbox)
    del host[B]
    hermes_files.ensure(sandbox)
    assert B not in pod(cluster) and A in pod(cluster)


def test_a_pod_without_the_marker_gets_everything_again(cluster, sandbox, hermes_files):
    hermes_files.ensure(sandbox)
    cluster.pod_of("c").clear()                   # pod restarted
    hermes_files.ensure(sandbox)
    assert pod(cluster) == {A: b"a", B: b"b", files.MARKER: b""}


def test_fresh_copies_everything_even_with_the_marker_present(cluster, sandbox, hermes_files):
    hermes_files.ensure(sandbox)
    cluster.pod_of("c")["/root/.hermes/stale"] = b"x"
    hermes_files.ensure(sandbox, fresh=True)
    assert "/root/.hermes/stale" not in pod(cluster)


def test_an_unreachable_sandbox_raises(cluster, sandbox, hermes_files):
    cluster.set_mode("c", "Suspended")
    with pytest.raises(Unreachable):
        hermes_files.ensure(sandbox)


def test_a_failed_copy_is_retried_on_the_next_ensure(cluster, sandbox, hermes_files, monkeypatch):
    real_write = sandbox.files.write
    def upload_down(path, data):
        raise OSError("upload failed")
    monkeypatch.setattr(sandbox.files, "write", upload_down)
    hermes_files.ensure(sandbox)                  # logged by FileSyncManager, not raised
    assert A not in pod(cluster)
    monkeypatch.setattr(sandbox.files, "write", real_write)
    hermes_files.ensure(sandbox)
    assert pod(cluster)[A] == b"a"


def test_without_hermess_file_sync_commands_run_without_the_files(cluster, sandbox, monkeypatch, caplog):
    """A Hermes release that moves the private file_sync module: no copy, one warning, no error."""
    monkeypatch.setattr(files, "FILE_SYNC_MISSING", "No module named 'terminal_backends.file_sync'")
    monkeypatch.setattr(files, "_missing_warned", False)
    def no_commands(*a, **k):
        raise AssertionError("must not touch the sandbox")
    monkeypatch.setattr(sandbox.commands, "run", no_commands)
    with caplog.at_level("WARNING"):
        files.HermesFiles(lambda: []).ensure(sandbox)
        files.HermesFiles(lambda: []).ensure(sandbox, fresh=True)
    assert len([r for r in caplog.records if "file_sync" in r.getMessage()]) == 1   # once per process
    assert A not in pod(cluster)
