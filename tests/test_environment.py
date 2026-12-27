"""AgentSandboxEnvironment and the provider, as Hermes calls them, on a real Sandboxes over the
in-memory cluster and SDK (tests/fakes.py).

The cleanup() cases follow docs/hermes-contract.md: persistent → suspend (claim and volume kept),
non-persistent → claim deleted, idempotent, never raising once the sandbox is released.
"""

import gc
import weakref
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import hermes_plugins.k8s_agent_sandbox as plugin  # loaded by conftest.py, as Hermes loads it
import pytest
from fakes import FakeCluster, FakeSdk
from hermes_plugins.k8s_agent_sandbox import environment, files, sandboxes
from hermes_plugins.k8s_agent_sandbox.settings import Settings

TASK = "session:cli:abc123"
CLAIM = sandboxes.claim_name(TASK)


@pytest.fixture
def cluster():
    return FakeCluster()


@pytest.fixture
def pool(cluster, monkeypatch):
    pool = sandboxes.Sandboxes(cluster, FakeSdk(cluster), Settings(orphan_idle=0, max_idle=0),
                               files=lambda: files.HermesFiles(lambda: []))
    monkeypatch.setattr(plugin, "_sandboxes", lambda: pool)
    monkeypatch.setattr(environment, "_bridge_paths", [])   # no grpc to locate in tests
    return pool


def create(task_id=TASK, config=None):
    return plugin.AgentSandboxProvider().create_environment(
        cwd="", timeout=60, task_id=task_id, container_config=config)


# --- Provider --------------------------------------------------------------------------------------

@pytest.mark.parametrize("task_id, config, persistent", [
    (TASK, {"container_persistent": True}, True),
    (TASK, {"container_persistent": False}, False),
    (TASK, None, True),
    ("prompt-backend-probe", {"container_persistent": True}, False),
])
def test_provider_creates_an_environment_on_the_tasks_sandbox(pool, cluster, task_id, config, persistent):
    env = create(task_id, config)
    assert env._persistent is persistent      # Hermes's is_persistent_env reads this attribute
    assert env.cwd == "/workspace"
    assert cluster.mode_of(sandboxes.claim_name(task_id)) == "Running"


# --- cleanup() -------------------------------------------------------------------------------------

def test_persistent_cleanup_suspends_and_keeps_the_claim(pool, cluster):
    create().cleanup()
    assert cluster.mode_of(CLAIM) == "Suspended"


def test_non_persistent_cleanup_deletes_the_claim(pool, cluster):
    create(config={"container_persistent": False}).cleanup()
    assert cluster.claim(CLAIM) is None


def test_cleanup_stops_long_lived_processes_and_is_idempotent(pool, cluster, monkeypatch):
    env = create()
    stopped = []
    monkeypatch.setattr(env, "stop_all_processes", lambda: stopped.append(True))
    env.cleanup()
    cluster.set_mode(CLAIM, "Running")        # another process resumed it meanwhile
    env.cleanup()                             # Hermes may call it again (eviction, __del__)
    assert stopped == [True]
    assert cluster.mode_of(CLAIM) == "Running"


def test_a_failing_process_stop_still_releases_the_sandbox(pool, cluster, monkeypatch):
    env = create()
    def fail():
        raise RuntimeError("bridge gone")
    monkeypatch.setattr(env, "stop_all_processes", fail)
    env.cleanup()
    assert cluster.mode_of(CLAIM) == "Suspended"


def test_a_dropped_environment_is_collected(pool):
    # Hermes owns the environment: nothing in the plugin may keep it alive.
    ref = weakref.ref(create())
    gc.collect()
    assert ref() is None


@pytest.fixture
def limited_pool(cluster, monkeypatch):
    settings = Settings(profile="reports", max_active=1, sync_files=False)
    pool = sandboxes.Sandboxes(cluster, FakeSdk(cluster), settings, files=files.RemoteOnlyFiles, interval=0)
    monkeypatch.setattr(plugin, "_sandboxes", lambda: pool)
    return pool


def test_cleanup_refuses_new_bridges_while_reaping(limited_pool, monkeypatch):
    env = create()
    stopping, proceed = Event(), Event()

    def stop_all():
        stopping.set()  # Hermes has already cleared the process table
        proceed.wait(5)

    monkeypatch.setattr(environment, "_bridge_paths", [])
    monkeypatch.setattr(environment.BaseEnvironment, "start_process", lambda *args: None, raising=False)
    monkeypatch.setattr(env, "stop_all_processes", stop_all)
    with ThreadPoolExecutor(max_workers=1) as executor:
        cleanup = executor.submit(env.cleanup)
        try:
            assert stopping.wait(2)
            assert env.exec_prefix() is None
            with pytest.raises(RuntimeError, match="clean"):
                env.start_process("late", ["cat"])
        finally:
            proceed.set()
        cleanup.result(timeout=2)


@pytest.mark.parametrize("method, args", [
    ("start_process", ("service", ["cat"])),
    ("stop_process", ("service",)),
    ("stop_all_processes", ()),
])
def test_cleanup_drains_process_calls_before_returning_capacity(limited_pool, monkeypatch, method, args):
    env = create()
    busy, proceed = Event(), Event()

    def process_call(self, *args):
        if not busy.is_set():  # cleanup's own stop_all_processes sees an empty table
            busy.set()
            assert proceed.wait(5)

    monkeypatch.setattr(environment.BaseEnvironment, method, process_call, raising=False)
    with ThreadPoolExecutor(max_workers=2) as executor:
        process = executor.submit(getattr(env, method), *args)
        try:
            assert busy.wait(2)
            cleanup = executor.submit(env.cleanup)
            with pytest.raises(TimeoutError):
                cleanup.result(timeout=0.1)
            with pytest.raises(TimeoutError, match="capacity"):
                limited_pool.acquire("other", persistent=True)
        finally:
            proceed.set()
        process.result(timeout=2)
        cleanup.result(timeout=2)
    limited_pool.acquire("other", persistent=True).release()


def test_cleanup_from_stream_target_is_deferred_until_start_unwinds(limited_pool, monkeypatch):
    env = create()
    targets = []

    def stream_target():
        env.cleanup()  # Hermes is still holding its non-reentrant process-table lock
        targets.append(env._lease.held)
        return "10.0.0.7:8080"

    monkeypatch.setattr(environment, "_bridge_paths", [])
    monkeypatch.setattr(env._lease, "stream_target", stream_target)
    monkeypatch.setattr(environment.BaseEnvironment, "start_process",
                        lambda self, *args: self.exec_prefix(), raising=False)
    assert env.start_process("service", ["cat"]) is None
    assert targets == [True]
    assert not env._lease.held


def test_cyclic_environment_keeps_capacity_through_process_and_claim_cleanup(limited_pool, cluster, monkeypatch):
    pool = limited_pool
    calls = []
    stopping, stopped, closing, closed = Event(), Event(), Event(), Event()
    env = create()
    claim = env._lease.claim
    handle = pool._sdk.handle(claim)
    close = handle.close_connection

    def stop_processes():
        calls.append("processes")
        stopping.set()
        stopped.wait(5)

    def close_connection():
        calls.append("claim")
        closing.set()
        closed.wait(5)
        close()

    env.stop_all_processes = stop_processes  # monkeypatching the instance would keep it alive
    monkeypatch.setattr(handle, "close_connection", close_connection)
    # The offline BaseEnvironment stub omits Hermes's __del__. Model its worker handoff,
    # delaying cleanup until after GC has called every weakref callback.
    gc.collect()
    pending = []
    monkeypatch.setattr(environment.BaseEnvironment, "__del__", lambda self: pending.append(self.cleanup),
                        raising=False)
    env.cycle = env
    ref = weakref.ref(env._lease)
    del env
    gc.collect()
    assert ref() is None
    with ThreadPoolExecutor(max_workers=2) as executor:
        try:
            cleanup = pending.pop()
            first = executor.submit(cleanup)
            assert stopping.wait(2)
            second = executor.submit(cleanup)
            assert calls == ["processes"] and not handle.closed
            assert pool._held_here(claim)  # still visible to the heartbeat and sweep
            with pytest.raises(TimeoutError, match="capacity"):
                pool.acquire("other", persistent=True)
            stopped.set()
            assert closing.wait(2)
            with pytest.raises(TimeoutError, match="capacity"):
                pool.acquire("other", persistent=True)
        finally:
            stopped.set()
            closed.set()
        first.result(timeout=2)
        second.result(timeout=2)
    assert calls == ["processes", "claim"] and handle.closed
    assert cluster.mode_of(claim) == "Suspended"
    pool.acquire("other", persistent=True).release()


@pytest.mark.parametrize("delete_first", [True, False])
def test_session_delete_waits_for_process_cleanup_to_return_capacity(limited_pool, monkeypatch, delete_first):
    env = create()
    stopping, proceed = Event(), Event()

    def stop_processes():
        stopping.set()
        proceed.wait(5)

    monkeypatch.setattr(env, "stop_all_processes", stop_processes)
    if delete_first:
        assert limited_pool.delete_session("abc123") == [env._lease.claim]
    with ThreadPoolExecutor(max_workers=1) as executor:
        cleanup = executor.submit(env.cleanup)
        try:
            assert stopping.wait(2)
            if not delete_first:
                assert limited_pool.delete_session("abc123") == [env._lease.claim]
            assert not env._lease.held
            with pytest.raises(TimeoutError, match="capacity"):
                limited_pool.acquire("other", persistent=True)
        finally:
            proceed.set()
        cleanup.result(timeout=2)
    limited_pool.acquire("other", persistent=True).release()


# --- Commands and streams --------------------------------------------------------------------------

def test_a_command_after_another_process_suspended_the_sandbox_resumes_it(pool, cluster):
    env = create()
    cluster.set_mode(CLAIM, "Suspended")
    env._before_execute()
    assert cluster.mode_of(CLAIM) == "Running"
    assert files.MARKER in cluster.pod_of(CLAIM)


def test_a_stream_into_a_suspended_sandbox_resumes_it(pool, cluster):
    env = create()
    cluster.set_mode(CLAIM, "Suspended")
    argv = env.exec_prefix(user="pn")
    assert cluster.mode_of(CLAIM) == "Running"
    assert argv[argv.index("--target") + 1] == "10.0.0.7:8080"
    assert argv[-4:] == ["runuser", "-u", "pn", "--"]


def test_a_command_runs_in_the_tasks_sandbox(pool, cluster):
    env = create()
    env._before_execute()
    proc = env._run_bash("touch /workspace/x")
    assert proc.wait(timeout=2) == 0
    assert "/workspace/x" in cluster.pod_of(CLAIM)


def test_exec_prefix_after_cleanup_is_none(pool):
    env = create()
    env.cleanup()
    assert env.exec_prefix() is None          # Hermes then treats the backend as unable to stream


def test_exec_prefix_refuses_a_user_that_is_no_account_name(pool):
    assert create().exec_prefix(user="pn; rm -rf /") is None
