"""Opt-in integration check with real Hermes (not the unit test stand-ins).

Run from a disposable Hermes installation. --live creates and deletes claims;
use a separate test namespace and no credentials. See docs/profiles.md.
"""

import argparse
import importlib.util
import os
import socket
import sys
import uuid
from pathlib import Path

from hermes_constants import (
    get_hermes_home,
    reset_hermes_home_override,
    set_hermes_home_override,
)


def load_plugin():
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location("sandbox_check", root / "__init__.py")
    plugin = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = plugin
    spec.loader.exec_module(plugin)
    return plugin


def check(plugin, *, live):
    provider = plugin.AgentSandboxProvider()
    policy = plugin.settings.Settings.profiles()
    if not policy or set(policy) != {"default", "reports"} or policy["default"].max_active != 1 or policy["default"].queue_timeout:
        raise RuntimeError("expected the dedicated single-slot example policy")
    if any(route.sync_files for route in policy.values()) or plugin._current_profile() != "default":
        raise RuntimeError("use an empty default home with file sync disabled")
    home = get_hermes_home()
    for name in ("reports", "unknown"):
        token = set_hermes_home_override(home / "profiles" / name)
        try:
            if plugin._current_profile() != name:
                raise RuntimeError("Hermes did not bind the requested profile")
            if name not in policy:
                try:
                    provider.create_environment(cwd="", timeout=5, task_id="session:cli:denied")
                except PermissionError:
                    continue
                raise AssertionError("unmapped profile was allowed")
        finally:
            reset_hermes_home_override(token)
    if plugin._current_profile() != "default":
        raise AssertionError("profile not restored")
    print("PASS: bound profile, unknown profile denied, default restored")
    if not live:
        return
    if not os.environ.get("KUBERNETES_SERVICE_HOST") or policy["default"].namespace != "sandbox-check":
        raise RuntimeError("live mode requires a disposable in-cluster sandbox-check namespace")

    def acquire():
        return provider.create_environment(cwd="/workspace", timeout=15, task_id="session:check:" + uuid.uuid4().hex,
                                           container_config={"container_persistent": False})

    first = acquire()
    try:
        result = first.execute("test ! -e /var/run/secrets/kubernetes.io/serviceaccount/token && hostname")
        if result["returncode"] or not result["output"].strip() or socket.gethostname() in result["output"].strip().splitlines():
            raise AssertionError("expected a different pod with no mounted ServiceAccount token")
        try:
            unexpected = acquire()
        except TimeoutError as exc:
            if "capacity" not in str(exc):
                raise
        else:
            unexpected.cleanup()
            raise AssertionError("over-capacity task was admitted")
        print("PASS: remote command, token absent, second task rejected")
    finally:
        first.cleanup()
    again = acquire()
    try:
        if again.execute("true")["returncode"]:
            raise AssertionError("execution after release failed")
        print("PASS: capacity returned after release")
    finally:
        again.cleanup()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    module = load_plugin()
    try:
        check(module, live=args.live)
    finally:
        module._unload()