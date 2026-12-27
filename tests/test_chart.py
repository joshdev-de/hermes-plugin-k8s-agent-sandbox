"""Offline checks of the optional chart. No Kubernetes credentials or cluster required."""

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parents[1]
CHART = ROOT / "charts/hermes-sandbox"


def helm(values, release="batch"):
    if not shutil.which("helm"):
        pytest.skip("requires Helm on PATH")
    return subprocess.run(
        ["helm", "template", release, str(CHART), "-n", "sandbox-batch", "-f", "-"],
        input=yaml.safe_dump(values or {}), text=True, capture_output=True, check=False,
    )


def render(values=None):
    result = helm(values)
    assert result.returncode == 0, result.stderr
    return {obj["kind"]: obj for obj in yaml.safe_load_all(result.stdout)}


def test_pool_uses_release_template():
    objects = render()
    for kind in ("SandboxTemplate", "SandboxWarmPool"):
        assert objects[kind]["apiVersion"] == "extensions.agents.x-k8s.io/v1beta1"
        assert objects[kind]["metadata"]["name"] == "batch"
    pool = objects["SandboxWarmPool"]["spec"]
    assert pool["sandboxTemplateRef"] == {"name": "batch"}
    assert pool["replicas"] == 1
    template = objects["SandboxTemplate"]["spec"]
    assert template["service"] is True
    assert "ResourceQuota" not in objects
    peer, = template["networkPolicy"]["ingress"][0]["from"]
    assert peer["podSelector"]["matchLabels"] == {"app": "hermes"}
    assert len(template["networkPolicy"]["egress"]) == 1
    assert template["envVarsInjectionPolicy"] == template["volumeClaimTemplatesPolicy"] == "Disallowed"
    pod = template["podTemplate"]["spec"]
    assert pod["runtimeClassName"] == "gvisor"
    assert pod["automountServiceAccountToken"] is False
    assert not any(pod.get(key) for key in ("hostPID", "hostIPC", "hostNetwork", "imagePullSecrets"))
    assert all("emptyDir" in volume for volume in pod["volumes"])
    for container in pod["containers"] + pod["initContainers"]:
        assert container["securityContext"]["allowPrivilegeEscalation"] is False
        assert container["securityContext"]["capabilities"]["drop"] == ["ALL"]
        assert not container["securityContext"].get("privileged")
    mounts = {v["mountPath"]: v["name"] for v in pod["containers"][0]["volumeMounts"]}
    assert mounts["/workspace"] == mounts["/root"] == "sandbox-data"
    assert mounts["/root/.hermes"] == "hermes-files"


def test_gateway_is_the_only_ingress_and_dns_the_only_egress():
    labels = {"app.kubernetes.io/name": "gateway", "tier": "trusted"}
    objects = render({"gateway": {"namespace": "agents", "serviceAccount": "agent", "podLabels": labels}})
    assert set(objects) == {"Role", "RoleBinding", "SandboxTemplate", "SandboxWarmPool"}
    assert all(obj["metadata"]["namespace"] == "sandbox-batch" for obj in objects.values())
    role, binding = objects["Role"], objects["RoleBinding"]
    assert binding["subjects"] == [{"kind": "ServiceAccount", "name": "agent", "namespace": "agents"}]
    assert binding["roleRef"]["name"] == role["metadata"]["name"]
    example = ROOT / "examples/kubernetes/04-hermes-rbac.yaml"
    expected = next(obj for obj in yaml.safe_load_all(example.read_text()) if obj["kind"] == "Role")
    assert role["rules"] == expected["rules"]
    spec = objects["SandboxTemplate"]["spec"]
    assert spec["networkPolicyManagement"] == "Managed"
    ingress, = spec["networkPolicy"]["ingress"]
    assert ingress["from"] == [{
        "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "agents"}},
        "podSelector": {"matchLabels": labels},
    }]
    assert [(p["port"], p["protocol"]) for p in ingress["ports"]] == [(8080, "TCP"), (9090, "TCP")]
    dns, = spec["networkPolicy"]["egress"]
    assert dns["to"] == [{
        "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
        "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
    }]
    assert {(p["port"], p["protocol"]) for p in dns["ports"]} == {(53, "TCP"), (53, "UDP")}


def test_storage_and_placement():
    selector = {"kubernetes.io/arch": "amd64"}
    objects = render({"replicas": 0, "nodeSelector": selector,
                      "storage": {"className": "nfs-csi", "accessMode": "ReadWriteMany", "size": "8Gi"}})
    assert objects["SandboxWarmPool"]["spec"]["replicas"] == 0
    spec = objects["SandboxTemplate"]["spec"]
    assert spec["podTemplate"]["spec"]["nodeSelector"] == selector
    pvc, = spec["volumeClaimTemplates"]
    assert pvc["spec"] == {"storageClassName": "nfs-csi", "accessModes": ["ReadWriteMany"],
                           "resources": {"requests": {"storage": "8Gi"}}}


def test_quota_includes_claims_and_resources_on_every_container():
    resources = {"requests": {"cpu": "200m", "memory": "512Mi"},
                 "limits": {"cpu": "1", "memory": "2Gi"}}
    objects = render({"quota": {"enabled": True, "pods": 3, "claims": 9, "limits": {"cpu": "4"}},
                      "resources": resources})
    quota = objects["ResourceQuota"]
    assert quota["metadata"]["namespace"] == "sandbox-batch"
    assert quota["spec"]["hard"] == {
        "pods": "3", "count/sandboxclaims.extensions.agents.x-k8s.io": "9",
        "requests.cpu": "4", "requests.memory": "8Gi", "limits.cpu": "4", "limits.memory": "32Gi",
    }
    pod = objects["SandboxTemplate"]["spec"]["podTemplate"]["spec"]
    assert pod["containers"][0]["resources"] == resources
    assert pod["initContainers"][0]["resources"] == resources


@pytest.mark.parametrize("values", [
    {"runtimeClassName": "runc"},
    {"replicas": -1},
    {"gateway": {"serviceAccount": ""}},
    {"gateway": {"namespace": "sandbox-batch"}},
    {"gateway": {"podLabels": {"app": True}}},
    {"storage": {"accessMode": "ReadOnlyMany"}},
    {"storage": {"size": "bad"}},
    {"quota": {"enabled": "false"}},
    {"quota": {"enabled": True, "claims": 0}},
    {"quota": {"enabled": True, "pods": 1}, "replicas": 2},
    {"resources": {"limits": {"memory": ""}}},
])
def test_invalid_values_fail_closed(values):
    assert helm(values).returncode != 0


def test_release_must_be_a_profile_compatible_dns_label():
    assert helm({}, release="batch.v2").returncode != 0


def test_metrics_example_tracks_warm_pool_capacity():
    config = yaml.safe_load((CHART / "examples/kube-state-metrics.yaml").read_text())
    pool, = config["spec"]["resources"]
    assert pool["groupVersionKind"] == {
        "group": "extensions.agents.x-k8s.io", "version": "v1beta1", "kind": "SandboxWarmPool",
    }
    assert [m["each"]["gauge"]["path"] for m in pool["metrics"]] == [
        ["spec", "replicas"], ["status", "readyReplicas"],
    ]
