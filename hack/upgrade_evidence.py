#!/usr/bin/env python3
"""Read-only rollout evidence and offline native receipt validation. Never reads Secrets."""

import argparse
import copy
import datetime as dt
import hashlib
import json
import os
import re
import subprocess
import tempfile
from contextlib import ExitStack
from ipaddress import IPv6Address
from pathlib import Path
from posixpath import normpath

from evidence_input import EvidenceError, canonical_json, require, strict_json_loads
from release_version import OPENNEBULA_74_PROVIDER_VERSION, parse_candidate_chart_version

TARGETS = {"hpldb": (3, "1.36"), "hplsvc": (10, "1.35"), "bravo": (13, "1.35")}
RC1_ROLLOUT_CONTEXT = "hpldb"
RC1_CHART_VERSION = "0.6.0-rc.1.one.7.4.2"
RC1_SOURCE_COMMIT = "af215b1d88f7132a7381109815d13fa39c403f40"
RC1_ARCHIVE_SHA256 = "33e5d9a8eaf2e21ff08648124aa0b2df7bdf67bcdc2f03ba6eb63757efd675b4"
RC1_CHART_REF = {"kind": "HelmChart", "name": "opennebula-csi-742-rc1", "namespace": "flux-system"}
RC1_REPOSITORY_NAME = "opennebula-csi-742-rc1-pages"
RC1_REPOSITORY_URL = "https://github.com/SparkAIUR/storage-provider-opennebula.git"
RC1_CHART_PATH = f"./charts/candidates/opennebula-csi-{RC1_CHART_VERSION}.tgz"
NATIVE_GATES = (
    "createDelete",
    "attachDetach",
    "attachedExpandReattach",
    "cloneResponseLoss",
    "cephfsRecovery",
    "lookupFaults",
    "quarantinePreserved",
    "fuseDrain",
    "detachedGrowthRejected",
    "diskSnapshotsRejected",
)
SHA = re.compile(r"[0-9a-f]{40}")
SHA256_HEX = re.compile(r"[0-9a-f]{64}")
OCI_DIGEST = re.compile(rf"sha256:{SHA256_HEX.pattern}")
_URI_REG_NAME_CHAR = r"(?:[A-Za-z0-9._~!$&'()*+,;=-]|%[0-9A-Fa-f]{2})"
_URI_PCHAR = rf"(?:{_URI_REG_NAME_CHAR}|[:@])"
_URI_PATH_CHAR = rf"(?:{_URI_PCHAR}|/)"
FILE_ARTIFACT_URI = re.compile(
    rf"file:(?://(?:localhost)?)?/{_URI_PCHAR}{_URI_PATH_CHAR}*", re.IGNORECASE | re.ASCII
)
ARTIFACT_URI = re.compile(
    r"(?P<scheme>[A-Za-z][A-Za-z0-9+.-]*):"
    rf"(?://(?P<host>{_URI_REG_NAME_CHAR}+|\[(?P<ipv6>[0-9A-Fa-f:.]+)\])"
    rf"(?::(?P<port>[0-9]+))?(?:/{_URI_PATH_CHAR}*)?"
    rf"|(?:/(?!/)|{_URI_PCHAR}){_URI_PATH_CHAR}*)"
    rf"(?:\?(?:{_URI_PCHAR}|[/?])*)?(?:#(?:{_URI_PCHAR}|[/?])*)?"
)
PACKAGED_SIDECARS = {
    "provisioner": "csi-provisioner",
    "attacher": "csi-attacher",
    "resizer": "csi-resizer",
    "registrar": "csi-node-driver-registrar",
    "liveness": "liveness-probe",
    "snapshotter": "csi-snapshotter",
}
PACKAGED_IMAGE_NAMES = {"opennebula-csi", *PACKAGED_SIDECARS.values()}
REQUIRED_NODE_CONTAINERS = {"opennebula-csi", PACKAGED_SIDECARS["registrar"], PACKAGED_SIDECARS["liveness"]}
REQUIRED_CONTROL_CONTAINERS = {
    "controller": {"opennebula-csi", *(PACKAGED_SIDECARS[name] for name in ("provisioner", "attacher", "resizer", "liveness"))},
    "inventory": {"inventory-controller"},
}
KUBERNETES_MINOR = re.compile(r"v[0-9]+\.[0-9]+")
_VERSION_SUFFIX = r"[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*"
KUBERNETES_GIT_VERSION = re.compile(
    rf"(?P<minor>{KUBERNETES_MINOR.pattern})\.[0-9]+"
    rf"(?:-{_VERSION_SUFFIX})?(?:\+{_VERSION_SUFFIX})?"
)
# CRI imageID forms that name a registry manifest: containerd/CRI-O report
# `repo@sha256:...`, dockershim reports `docker-pullable://repo@sha256:...`.
# A bare `sha256:...` or `docker://sha256:...` is a local image (config) ID,
# not a registry manifest digest, so it is treated as unknown.
# Repository names follow the distribution reference grammar.
_PATH_COMPONENT = r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*"
_DOMAIN_COMPONENT = r"[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?"
_DOMAIN = rf"(?:{_DOMAIN_COMPONENT}(?:\.{_DOMAIN_COMPONENT})*|\[[a-fA-F0-9:]+\])(?::[0-9]+)?"
_REPOSITORY = rf"(?:{_DOMAIN}/)?{_PATH_COMPONENT}(?:/{_PATH_COMPONENT})*"
IMAGE_REFERENCE = re.compile(rf"{_REPOSITORY}@{OCI_DIGEST.pattern}")
RUNTIME_IMAGE_ID = re.compile(
    rf"(?:docker-pullable://)?{_REPOSITORY}@({OCI_DIGEST.pattern})"
)


def ready(obj):
    metadata = obj["metadata"]
    status = obj.get("status", {})
    return (
        not metadata.get("deletionTimestamp")
        and status.get("observedGeneration") == metadata["generation"]
        and any(c.get("type") == "Ready" and c.get("status") == "True" for c in status.get("conditions", []))
    )


def require_not_terminating(obj, name):
    require(not obj["metadata"].get("deletionTimestamp"), f"{name} is terminating")


def kubernetes_minor(version, *, public=False):
    pattern = KUBERNETES_MINOR if public else KUBERNETES_GIT_VERSION
    match = pattern.fullmatch(version) if isinstance(version, str) else None
    require(match is not None, "invalid Kubernetes version")
    return version if public else match["minor"]


def control_pod_workload_uid(pod, replicasets):
    owners = [
        o["uid"]
        for o in pod["metadata"].get("ownerReferences", [])
        if o.get("controller") is True
    ]
    require(len(owners) == 1, "control pod owner ambiguous")
    uid = owners[0]
    if uid not in replicasets:
        return uid
    require_not_terminating(replicasets[uid], "control Pod's owning ReplicaSet")
    owners = [
        o["uid"]
        for o in replicasets[uid]["metadata"].get("ownerReferences", [])
        if o.get("controller") is True
    ]
    require(len(owners) == 1, "replicaset owner ambiguous")
    return owners[0]


def rollout_node_images(ds, revision, expected_revision, images):
    require_not_terminating(ds, "node DaemonSet")
    require_not_terminating(revision, "node ControllerRevision")
    ds_meta = ds["metadata"]
    revision_meta = revision["metadata"]
    require(ds_meta.get("namespace") == "kube-system" and ds_meta.get("name") == "opennebula-csi-node"
            and nonempty_text(ds_meta.get("uid")), "hpldb node DaemonSet identity is unverified")
    require(
        revision_meta.get("namespace") == ds_meta["namespace"]
        and revision_meta["name"] == ds_meta["name"] + "-" + expected_revision
        and any(
            o.get("uid") == ds_meta["uid"] and o.get("controller") is True
            for o in revision_meta.get("ownerReferences", [])
        ),
        "candidate revision not owned by daemonset",
    )
    live_template = ds["spec"]["template"]
    revision_template = revision["data"]["spec"]["template"]
    require(
        revision_template.get("$patch") == "replace"
        and {k: v for k, v in revision_template.items() if k != "$patch"} == live_template,
        "candidate revision does not match current daemonset template",
    )
    containers = containers_by_name(live_template["spec"]["containers"])
    require(
        REQUIRED_NODE_CONTAINERS <= containers.keys(),
        "required node containers missing from current template",
    )
    pins = {name: container["image"] for name, container in containers.items()}
    require(all(images.get(name) == pin for name, pin in pins.items()), "template candidate differs")
    return pins


RC1_STRICT_NODE_BINDING = "ONE_CSI_CEPHFS_STRICT_NODE_BINDING"
RC1_INVENTORY_NAMESPACE = "ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE"
RC1_NODE_ARGS = ["--endpoint=$(CSI_ENDPOINT)", "--nodeid=$(NODE_ID)"]
RC1_NODE_ID_ENV = {"name": "NODE_ID", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}}
RC1_CONTROL_DRIVER = {"controller": "opennebula-csi", "inventory": "inventory-controller"}
RC1_NODE_ENV = {
    RC1_STRICT_NODE_BINDING: "true",
    "ONE_CSI_NODE_REQUIRE_TOPOLOGY": "true",
}
RC1_BINDING_READS = (
    ("get", "persistentvolumes", False),
    ("list", "persistentvolumes", False),
    ("get", "persistentvolumeclaims", True),
)


KUBE_API_CREDENTIAL_PATH = "/var/run/secrets/kubernetes.io/serviceaccount"


def credential_mounts(driver):
    return [mount for mount in driver.get("volumeMounts", [])
            if (path := normpath(mount["mountPath"])) == KUBE_API_CREDENTIAL_PATH
            or path.startswith(KUBE_API_CREDENTIAL_PATH + "/")
            or KUBE_API_CREDENTIAL_PATH.startswith(path.rstrip("/") + "/")]


def require_node_automount(spec, account_setting):
    pod_setting = spec.get("automountServiceAccountToken")
    require(all(setting is None or type(setting) is bool for setting in (pod_setting, account_setting)),
            "hpldb node ServiceAccount automount policy is unverified")
    effective = account_setting if pod_setting is None else pod_setting
    require(effective is not False, "hpldb node ServiceAccount token automount is disabled")


def require_rc1_inventory_namespace(env):
    entries = [entry for entry in env if entry.get("name") == RC1_INVENTORY_NAMESPACE]
    require(entries == [{"name": RC1_INVENTORY_NAMESPACE, "value": "kube-system"}],
            f"hpldb driver requires literal {RC1_INVENTORY_NAMESPACE}=kube-system")


def require_rc1_node_identity(args, env):
    require(isinstance(args, list) and args[:2] == RC1_NODE_ARGS and all(
        isinstance(arg, str) and "$(" not in arg.partition("=")[0]
        and not re.match(r"^--?nodeid(?:=|$)", arg) for arg in args[2:]
    ), "hpldb node driver requires the chart-generated --nodeid argument")
    entries = [entry for entry in env if entry.get("name") == "NODE_ID"]
    require(len(entries) == 1 and entries[0].get("value", "") == ""
            and entries[0].get("valueFrom") in (
                RC1_NODE_ID_ENV["valueFrom"], {"fieldRef": {"apiVersion": "v1", "fieldPath": "spec.nodeName"}},
            ), "hpldb node driver requires one NODE_ID from spec.nodeName")


def require_rc1_node_binding_env(env):
    require(not any(
        entry.get("name") in ("KUBERNETES_SERVICE_HOST", "KUBERNETES_SERVICE_PORT") for entry in env
    ), "hpldb node driver overrides in-cluster Kubernetes settings")
    require(not any(
        entry.get("name") in ("HTTPS_PROXY", "https_proxy")
        and (entry.get("value", "") != "" or entry.get("valueFrom") is not None)
        for entry in env
    ), "hpldb node driver Kubernetes HTTPS proxy routing is unverified")
    for name, value in RC1_NODE_ENV.items():
        entries = [entry for entry in env if entry.get("name") == name]
        require(entries == [{"name": name, "value": value}], f"hpldb node driver requires literal {name}={value}")


def rc1_node_account(spec):
    driver = containers_by_name(spec["containers"]).get("opennebula-csi")
    require(driver is not None, "hpldb node driver container is missing")
    require(not driver.get("envFrom"), "hpldb node driver overrides in-cluster Kubernetes settings")
    env = driver.get("env", [])
    require_rc1_node_binding_env(env)
    require_rc1_inventory_namespace(env)
    require(not driver.get("command"), "hpldb node driver requires the chart image entrypoint")
    require_rc1_node_identity(driver.get("args"), env)
    gates = [entry for entry in env if entry.get("name") == "ONE_CSI_FEATURE_GATES"]
    require(len(gates) == 1 and isinstance(gates[0].get("value"), str) and "valueFrom" not in gates[0],
            "hpldb node driver feature gates are unverified")
    topology = [value.strip() for key, _, value in (pair.partition("=") for pair in gates[0]["value"].split(","))
                if key.strip() == "topologyAccessibility"]
    require(topology == ["true"], "hpldb node driver requires topologyAccessibility=true")
    account = spec.get("serviceAccountName")
    require(nonempty_text(account) and spec.get("serviceAccount", account) == account,
            "hpldb node ServiceAccount is unverified")
    return account


def require_rc1_node_pod(pod, account, account_automount):
    spec = pod["spec"]
    require(pod["metadata"].get("namespace") == "kube-system"
            and rc1_node_account(spec) == account,
            "replacement node ServiceAccount or namespace differs")
    require_node_automount(spec, account_automount)
    driver = containers_by_name(spec["containers"])["opennebula-csi"]
    mounts = credential_mounts(driver)
    require(len(mounts) == 1 and mounts[0].get("mountPath") == KUBE_API_CREDENTIAL_PATH
            and mounts[0].get("readOnly") is True
            and not mounts[0].get("subPath") and not mounts[0].get("subPathExpr"),
            "hpldb node driver Kubernetes credential mount is unverified")
    volumes = [volume for volume in spec.get("volumes", []) if volume.get("name") == mounts[0].get("name")]
    require(len(volumes) == 1 and set(volumes[0]) == {"name", "projected"},
            "hpldb node driver credential volume is not projected")
    projected = volumes[0]["projected"]
    sources = projected.get("sources", [])
    mode = projected.get("defaultMode", 0o644)
    require(len(sources) == 3 and all(len(source) == 1 for source in sources)
            and type(mode) is int and 0 <= mode <= 0o777 and mode & 0o400,
            "hpldb node driver credential projection is incomplete")
    token, ca, namespace = (next((source[key] for source in sources if key in source), {}) for key in (
        "serviceAccountToken", "configMap", "downwardAPI",
    ))
    expiry = token.get("expirationSeconds", 3600)
    require(token.get("path") == "token" and token.get("audience", "") == ""
            and type(expiry) is int and expiry >= 600,
            "hpldb node driver Kubernetes token projection is unverified")
    require(ca.get("name") == "kube-root-ca.crt" and ca.get("optional", False) is False
            and ca.get("items") == [{"key": "ca.crt", "path": "ca.crt"}],
            "hpldb node driver Kubernetes CA projection is unverified")
    require(namespace.get("items") == [{
        "path": "namespace", "fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.namespace"},
    }], "hpldb node driver Kubernetes namespace projection is unverified")


def require_rc1_node_template(ds, account_automount):
    spec = ds["spec"]["template"]["spec"]
    require_node_automount(spec, account_automount)
    driver = containers_by_name(spec["containers"])["opennebula-csi"]
    require(not credential_mounts(driver), "hpldb node template masks the Kubernetes credential mount")


def rc1_node_names(bundle, context=RC1_ROLLOUT_CONTEXT):
    names = [pod["spec"].get("nodeName") for pod in bundle["nodePods"]["items"]]
    require(len(names) == TARGETS[context][0]
            and all(nonempty_text(name) for name in names) and len(set(names)) == len(names),
            "eligible node coverage differs")
    return names


def node_ready(node):
    return any(
        c.get("type") == "Ready" and c.get("status") == "True"
        for c in node.get("status", {}).get("conditions", [])
    )


def read_rc1_node_census(kc):
    try:
        return strict_json_loads(kc("get", "--raw", "/api/v1/nodes"))
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        raise EvidenceError("cannot read Node census") from None


def require_rc1_ready_nodes(census, names, *, selected=None, require_topology=False, context=RC1_ROLLOUT_CONTEXT):
    require(len(names) == TARGETS[context][0]
            and all(nonempty_text(name) for name in names), "eligible pod coverage differs")
    require(isinstance(census, dict) and census.get("kind") == "NodeList"
            and isinstance(census.get("items"), list), "incomplete Node census")
    metadata = census.get("metadata", {})
    require(nonempty_text(metadata.get("resourceVersion")) and not metadata.get("continue"),
            "incomplete Node census")
    nodes = {}
    for node in census["items"]:
        name = node.get("metadata", {}).get("name")
        if name in names:
            require(name not in nodes, f"duplicate Node {name} in census")
            if require_topology:
                labels = node["metadata"].get("labels", {})
                label = labels.get("topology.opennebula.sparkaiur.io/system-ds")
                require(isinstance(label, str) and re.fullmatch(r"0|[1-9][0-9]{0,18}", label)
                        and int(label) <= 2**63 - 1
                        and "topology.opennebula.sparkaiur.io/system-ds-conflict" not in labels,
                        f"Node {name} system datastore topology is unverified")
            nodes[name] = node
    seen = set()
    if selected is not None:
        require(selected in nodes, "cannot verify approved node in Node census")
        seen.add(nodes[selected]["metadata"].get("uid"))
    for name in sorted(names):
        if name == selected:
            continue
        require(name in nodes, f"cannot verify peer Node {name} in Node census")
        node = nodes[name]
        uid = node["metadata"].get("uid")
        require(nonempty_text(uid) and uid not in seen, f"peer Node {name} identity is unverified")
        require_not_terminating(node, f"peer Node {name}")
        require(node_ready(node), f"peer Node {name} is not Ready")
        seen.add(uid)
    return nodes


def rc1_authority_reads(node_names):
    yield from RC1_BINDING_READS
    for name in sorted(node_names):
        yield "get", f"nodes/{name}", False


def rc1_binding_authority(kc, get, ds, revision, account, node_names):
    def read_account():
        obj = get("-n", "kube-system", "get", "serviceaccount", account)
        meta = obj["metadata"]
        require(obj.get("kind") == "ServiceAccount" and meta.get("name") == account
                and meta.get("namespace") == "kube-system" and nonempty_text(meta.get("uid"))
                and not meta.get("deletionTimestamp"), "hpldb node ServiceAccount identity is unverified")
        return meta["uid"], obj.get("automountServiceAccountToken")

    uid, automount = read_account()
    require_rc1_node_template(ds, automount)
    subject = (
        f"--as=system:serviceaccount:kube-system:{account}",
        "--as-group=system:serviceaccounts",
        "--as-group=system:serviceaccounts:kube-system",
        "--as-group=system:authenticated",
    )
    reads = {}
    for verb, resource, all_namespaces in rc1_authority_reads(node_names):
        key = f"{verb} {resource}"
        try:
            answer = kc("auth", "can-i", verb, resource, *subject,
                        *(("--all-namespaces",) if all_namespaces else ())).strip()
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            raise EvidenceError(f"hpldb node ServiceAccount cannot verify {key}") from None
        require(answer == "yes", f"hpldb node ServiceAccount denied {key}")
        reads[key] = True
    require(read_account() == (uid, automount), "hpldb node ServiceAccount changed during binding authority check")
    return {
        "daemonSetUID": ds["metadata"]["uid"], "generation": ds["metadata"]["generation"],
        "revision": revision, "serviceAccount": account, "serviceAccountUID": uid,
        "serviceAccountAutomount": automount, "reads": reads,
    }


def require_rc1_binding_readback(bundle, ds, revision, account, node_names):
    proof = bundle.get("cephfsNodeBindingAuthority")
    require(isinstance(proof, dict)
            and proof.get("daemonSetUID") == ds["metadata"]["uid"]
            and type(proof.get("generation")) is int
            and proof["generation"] == ds["metadata"]["generation"]
            and proof.get("revision") == revision and proof.get("serviceAccount") == account
            and nonempty_text(proof.get("serviceAccountUID")),
            "hpldb CephFS binding authority does not match the node revision")
    reads = proof.get("reads")
    expected = {f"{verb} {resource}" for verb, resource, _ in rc1_authority_reads(node_names)}
    require(isinstance(reads, dict) and reads.keys() == expected
            and all(value is True for value in reads.values()),
            "hpldb node ServiceAccount binding reads are unverified")
    require("serviceAccountAutomount" in proof, "hpldb node ServiceAccount automount evidence is missing")
    automount = proof["serviceAccountAutomount"]
    require_rc1_node_template(ds, automount)
    return automount


def require_shared_driver_image(images):
    driver_pin = images["opennebula-csi"]
    require(
        images.get("inventory-controller", driver_pin) == driver_pin,
        "inventory controller must share the exact CSI driver image reference",
    )


def recorded_quarantine(candidate, cluster):
    inventories = candidate.get("quarantineExceptions")
    require(
        isinstance(inventories, dict) and isinstance(inventories.get(cluster), list),
        "recorded quarantine inventories are required",
    )
    return inventories[cluster]


def validate_rc1_candidate(candidate, context=RC1_ROLLOUT_CONTEXT):
    for field, pattern in (
        ("sourceCommit", SHA), ("sourceTree", SHA), ("chartPagesCommit", SHA), ("chartArchiveSHA256", SHA256_HEX),
    ):
        value = candidate.get(field)
        require(isinstance(value, str) and pattern.fullmatch(value), f"invalid candidate {field}")
    require(
        candidate.get("chartVersion") == RC1_CHART_VERSION,
        f"invalid candidate chartVersion for hpldb, expected {RC1_CHART_VERSION}",
    )
    require(nonempty_text(candidate.get("clusterUIDs", {}).get(context)),
            "invalid candidate hpldb cluster UID")
    images = candidate.get("images")
    required = REQUIRED_NODE_CONTAINERS.union(*REQUIRED_CONTROL_CONTAINERS.values())
    require(isinstance(images, dict), "candidate image pins are required")
    for name in sorted(required):
        pin = images.get(name)
        require(isinstance(pin, str) and IMAGE_REFERENCE.fullmatch(pin), f"invalid candidate image pin for {name}")
    require_shared_driver_image(images)
    return recorded_quarantine(candidate, context)


CSI_HELM_RELEASE = ("-n", "kube-system", "get", "helmrelease", "opennebula-csi")
CSI_CONTROL_WORKLOADS = {
    "controller": ("-n", "kube-system", "get", "statefulset", "opennebula-csi-controller"),
    "inventory": ("-n", "kube-system", "get", "deployment", "opennebula-csi-inventory"),
}


CSI_REVISIONS = ("-n", "kube-system", "get", "controllerrevisions")
CSI_CONTROL_REPLICA_SETS = ("-n", "kube-system", "get", "replicasets", "-l", "app.kubernetes.io/instance=opennebula-csi")
CSI_CONTROL_PODS = (
    "-n", "kube-system", "get", "pods", "-l",
    "app.kubernetes.io/instance=opennebula-csi,app.kubernetes.io/component in (controller,inventory-controller)",
)
CSI_ROLLOUT_PODS = ("-n", "kube-system", "get", "pods")


def require_rollout_minor(version, minor, *, public=False):
    require(kubernetes_minor(version, public=public) == f"v{minor}", "unexpected Kubernetes minor")


def control_workload_images(workload, key, images, *, rc1=False):
    declared = workload["spec"]["template"]["spec"]["containers"]
    containers = containers_by_name(declared) if declared else {}
    require(
        REQUIRED_CONTROL_CONTAINERS[key] <= containers.keys(),
        f"required {key} containers missing from workload template",
    )
    if rc1:
        if key == "controller":
            require(PACKAGED_SIDECARS["snapshotter"] not in containers,
                    "hpldb controller workload must omit csi-snapshotter")
        require_rc1_inventory_namespace(containers[RC1_CONTROL_DRIVER[key]].get("env", []))
    pins = {name: container.get("image") for name, container in containers.items()}
    for name, pin in pins.items():
        expected = images.get(name)
        require(
            isinstance(expected, str) and IMAGE_REFERENCE.fullmatch(expected) and pin == expected,
            f"{key} workload image pin differs for {name}",
        )
    return pins


def owned_by_workload(resource, workload):
    owners = [o for o in resource["metadata"].get("ownerReferences", []) if o.get("controller") is True]
    expected = workload["metadata"]
    return (
        len(owners) == 1
        and (owners[0].get("apiVersion"), owners[0].get("kind"), owners[0].get("name"), owners[0].get("uid"))
        == (workload["apiVersion"], workload["kind"], expected["name"], expected["uid"])
        and resource["metadata"].get("namespace") == expected["namespace"]
    )


def without_template_hash(template):
    metadata = template.get("metadata", {})
    labels = {key: value for key, value in metadata.get("labels", {}).items() if key != "pod-template-hash"}
    return {**template, "metadata": {**metadata, "labels": labels}}


def rc1_controller_pod(pod, workload):
    meta = pod["metadata"]
    name = CSI_CONTROL_WORKLOADS["controller"][-1]
    labels = meta.get("labels", {})
    return (
        re.fullmatch(re.escape(name) + r"-[0-9]+", meta.get("name") or "") is not None
        or (labels.get("app.kubernetes.io/instance"), labels.get("app.kubernetes.io/component"))
        == ("opennebula-csi", "controller")
        or any(
            ref.get("controller") is True
            and (ref.get("uid") == workload["metadata"].get("uid")
                 or (ref.get("kind"), ref.get("name")) == ("StatefulSet", name))
            for ref in meta.get("ownerReferences", [])
        )
    )


def rc1_rollout_pods(census, controller):
    require(isinstance(census.get("items"), list) and not census.get("metadata", {}).get("continue"),
            "incomplete final CSI pod census")
    nodes, controls = [], []
    for pod in census["items"]:
        labels = pod["metadata"].get("labels", {})
        component = labels.get("app.kubernetes.io/component")
        if rc1_controller_pod(pod, controller):
            controls.append(pod)
        elif labels.get("app.kubernetes.io/instance") == "opennebula-csi":
            if component == "node":
                nodes.append(pod)
            elif component == "inventory-controller":
                controls.append(pod)
    return nodes, controls


def require_rc1_single_controller(workload, pods):
    meta, status = workload["metadata"], workload.get("status", {})
    name, uid, generation = meta.get("name"), meta.get("uid"), meta.get("generation")
    require(
        (workload.get("apiVersion"), workload.get("kind"), meta.get("namespace"), name)
        == ("apps/v1", "StatefulSet", "kube-system", CSI_CONTROL_WORKLOADS["controller"][-1])
        and nonempty_text(uid) and not meta.get("deletionTimestamp"),
        "hpldb CSI controller StatefulSet identity is unverified",
    )
    replicas = workload["spec"].get("replicas")
    revision = status.get("updateRevision")
    require(
        type(replicas) is int and replicas == 1
        and type(generation) is int and generation > 0
        and type(status.get("observedGeneration")) is int and status["observedGeneration"] == generation
        and all(type(status.get(field)) is int and status[field] == 1
                for field in ("replicas", "readyReplicas", "currentReplicas", "updatedReplicas", "availableReplicas"))
        and nonempty_text(revision) and status.get("currentRevision") == revision,
        "hpldb requires one Ready CSI controller replica at the current StatefulSet revision",
    )
    controllers = [pod for pod in pods if rc1_controller_pod(pod, workload)]
    require(len(controllers) == 1, "hpldb requires exactly one observed CSI controller Pod")
    pod = controllers[0]
    pod_meta = pod["metadata"]
    pod_uid = pod_meta.get("uid")
    require(nonempty_text(pod_uid) and pod_uid != uid and pod_meta.get("name") == name + "-0"
            and owned_by_workload(pod, workload),
            "hpldb CSI controller Pod identity or StatefulSet owner is unverified")
    require(not pod_meta.get("deletionTimestamp"), "controller pod terminating")
    require(pod_meta.get("labels", {}).get("controller-revision-hash") == revision, "old control pod revision")
    require(pod.get("status", {}).get("phase") == "Running", "pod not Running")
    require(pod_condition_ready(pod), "pod Ready condition is not True")
    declared, observed = pod_containers(pod)
    require(REQUIRED_CONTROL_CONTAINERS["controller"] <= declared.keys(), "required controller containers missing")
    require(all(container.get("ready") is True for container in observed.values()),
            "hpldb CSI controller Pod containers are not Ready")
    return uid, generation, revision, pod_uid


def check_rollout_control_pods(workloads, revisions, replica_sets, pods, candidate):
    for census in (revisions, replica_sets, pods):
        require(isinstance(census.get("items"), list) and not census.get("metadata", {}).get("continue"),
                "incomplete control workload census")
    require_rc1_single_controller(workloads["controller"], pods["items"])
    images = candidate["images"]
    owners = {}
    workload_uids = set()
    for key, kind in (("controller", "StatefulSet"), ("inventory", "Deployment")):
        workload = workloads[key]
        meta, spec, status = workload["metadata"], workload["spec"], workload.get("status", {})
        uid, generation = meta.get("uid"), meta.get("generation")
        require(
            (workload.get("apiVersion"), workload.get("kind"), meta.get("namespace"), meta.get("name"))
            == ("apps/v1", kind, "kube-system", CSI_CONTROL_WORKLOADS[key][-1])
            and nonempty_text(uid) and uid not in workload_uids and not meta.get("deletionTimestamp"),
            f"{key} workload identity is unverified",
        )
        workload_uids.add(uid)
        replicas = spec.get("replicas", 1)
        require(
            type(generation) is int and generation > 0 and status.get("observedGeneration") == generation
            and type(replicas) is int and replicas > 0
            and all(type(status.get(field)) is int and status[field] == replicas for field in ("readyReplicas", "updatedReplicas")),
            f"{key} workload revision is not ready",
        )
        pins = control_workload_images(workload, key, images, rc1=True)
        if key == "controller":
            revision = status.get("updateRevision")
            require(nonempty_text(revision) and status.get("currentRevision") == revision, "controller revision has not converged")
            current = [r for r in revisions["items"] if r["metadata"].get("name") == revision]
            require(
                len(current) == 1 and current[0].get("apiVersion") == "apps/v1" and current[0].get("kind") == "ControllerRevision"
                and nonempty_text(current[0]["metadata"].get("uid")) and not current[0]["metadata"].get("deletionTimestamp")
                and owned_by_workload(current[0], workload),
                "current controller revision is unowned or ambiguous",
            )
            template = current[0].get("data", {}).get("spec", {}).get("template", {})
            require(template.get("$patch") == "replace"
                    and {k: v for k, v in template.items() if k != "$patch"} == spec["template"],
                    "current controller revision differs from its workload template")
            owner, label, label_value = workload, "controller-revision-hash", revision
        else:
            revision_key = "deployment.kubernetes.io/revision"
            revision = meta.get("annotations", {}).get(revision_key)
            require(isinstance(revision, str) and re.fullmatch(r"[1-9][0-9]*", revision), "inventory deployment revision is unverified")
            current = [r for r in replica_sets["items"] if owned_by_workload(r, workload)
                       and r["metadata"].get("annotations", {}).get(revision_key) == revision]
            require(len(current) == 1, "current inventory ReplicaSet is unowned or ambiguous")
            owner = current[0]
            label = "pod-template-hash"
            template = owner["spec"]["template"]
            label_value = template.get("metadata", {}).get("labels", {}).get(label)
            require(
                owner.get("apiVersion") == "apps/v1" and owner.get("kind") == "ReplicaSet"
                and nonempty_text(owner["metadata"].get("name")) and nonempty_text(owner["metadata"].get("uid"))
                and not owner["metadata"].get("deletionTimestamp") and nonempty_text(label_value)
                and owner["spec"].get("selector", {}).get("matchLabels", {}).get(label) == label_value
                and without_template_hash(template) == without_template_hash(spec["template"]),
                "current inventory ReplicaSet differs from its workload template",
            )
        owner_uid = owner["metadata"]["uid"]
        require(owner_uid not in owners, "control pod ownership is ambiguous")
        owners[owner_uid] = (owner, label, label_value, pins, replicas, RC1_CONTROL_DRIVER[key])

    counts = dict.fromkeys(owners, 0)
    pod_uids = set()
    for pod in pods["items"]:
        metadata = pod["metadata"]
        uid = metadata.get("uid")
        require(nonempty_text(uid) and uid not in pod_uids and not metadata.get("deletionTimestamp"),
                "control pod UID is missing or ambiguous, or pod terminating")
        pod_uids.add(uid)
        references = [r.get("uid") for r in metadata.get("ownerReferences", []) if r.get("controller") is True]
        require(len(references) == 1 and references[0] in owners, "unowned control pod or old inventory ReplicaSet")
        owner_uid = references[0]
        owner, label, label_value, pins, _, driver_name = owners[owner_uid]
        require(owned_by_workload(pod, owner), "unowned control pod")
        require(metadata.get("labels", {}).get(label) == label_value, "old control pod revision")
        require(check_pod(pod, images, candidate.get("resolvedImageDigests", {}), stable=True) == pins,
                "control pod template differs")
        driver = containers_by_name(pod["spec"]["containers"])[driver_name]
        require_rc1_inventory_namespace(driver.get("env", []))
        counts[owner_uid] += 1
    require(all(counts[uid] == evidence[4] for uid, evidence in owners.items()),
            "controller/inventory pod coverage differs")


def exact_rollout_chart_pin(desired):
    if not isinstance(desired, str):
        return None
    normalized = desired.strip().removeprefix("=").strip().removeprefix("v")
    if re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?", normalized):
        return normalized
    return None


def require_legacy_rollout_version(*versions):
    require(RC1_CHART_VERSION not in versions,
            "live OpenNebula 7.4.2 RC1 requires the exact supervised hpldb rollout")


def require_rc1_preflight(spec, candidate, context=RC1_ROLLOUT_CONTEXT):
    values = spec.get("values", {})
    preflight = values.get("preflight", {}) if isinstance(values, dict) else {}
    require(isinstance(preflight, dict) and preflight.get("enabled") is True
            and preflight.get("failReleaseOnError") is True,
            "hpldb HelmRelease must explicitly enable blocking preflight")
    for action in ("install", "upgrade"):
        settings = spec.get(action, {})
        require(isinstance(settings, dict) and settings.get("disableHooks", False) is False,
                f"hpldb HelmRelease must run {action} hooks")

    digest = candidate["images"]["opennebula-csi"].rsplit("@", 1)[1]
    hook_image = preflight.get("image", {})
    require(isinstance(hook_image, dict)
            and (not any(hook_image.get(key) for key in ("repository", "tag", "digest"))
                 or hook_image.get("digest") == digest),
            "hpldb preflight must use the reviewed candidate image digest")

    def datastore_ids(entries):
        if not isinstance(entries, list):
            return set()
        ids = set()
        for entry in entries:
            value = str(entry)
            if type(entry) not in (int, str) or not re.fullmatch(r"0|[1-9][0-9]*", value) or value in ids:
                return set()
            ids.add(value)
        return ids

    profile = candidate.get("rolloutProfiles", {}).get(context, {})
    if context == RC1_ROLLOUT_CONTEXT:
        audited = datastore_ids(candidate.get("hpldbPreflightDatastores"))
        require(len(audited) == 6, "private hpldb preflight audit must contain six distinct datastore IDs")
        bridge_hash = candidate.get("hpldbBridgePolicySHA256")
    else:
        audited = datastore_ids(profile["preflightDatastores"])
        require(audited and len(audited) == len(profile["preflightDatastores"]), "invalid reviewed datastore audit")
        bridge_hash = profile["bridgePolicySHA256"]
    require(datastore_ids(preflight.get("datastores")) == audited,
            "hpldb preflight must cover the exact reviewed audit datastore scope")

    driver = values["driver"]
    policy = driver.get("cephBridgeIdentities")
    require(isinstance(policy, dict) and type(policy.get("version")) is int and policy["version"] == 1
            and isinstance(policy.get("datastores"), list),
            "hpldb preflight requires the reviewed inline Ceph bridge policy")
    entries = policy["datastores"]
    require(all(isinstance(entry, dict) and type(entry.get("datastoreID")) is int for entry in entries),
            "hpldb preflight requires explicit bridge datastore IDs")
    bridge_ids = datastore_ids([entry["datastoreID"] for entry in entries])
    require(bridge_ids and bridge_ids <= audited,
            "hpldb preflight must audit every explicitly bound bridge datastore")
    require(bridge_hash == hashlib.sha256(canonical_json(policy).encode()).hexdigest(),
            "hpldb preflight bridge policy differs from private review")


def require_rollout_release_identity(release, *, rc1):
    target = "hpldb HelmRelease" if rc1 else "rollout HelmRelease"
    metadata = release.get("metadata", {}) if isinstance(release, dict) else {}
    require(
        isinstance(release, dict) and release.get("kind") == "HelmRelease" and isinstance(metadata, dict)
        and (metadata.get("namespace"), metadata.get("name")) == ("kube-system", "opennebula-csi"),
        f"unexpected {target} identity",
    )
    require(not metadata.get("deletionTimestamp"), f"{target} is terminating")


def require_preserving_helm_actions(spec):
    for action in ("install", "upgrade"):
        settings = spec.get(action)
        require(isinstance(settings, dict), "strategy must be explicit")
        strategy = settings.get("strategy")
        require(isinstance(strategy, dict) and strategy.get("name") == "RemediateOnFailure",
                "strategy must be explicit")
        require(settings.get("disableWait") is False and settings.get("disableWaitForJobs") is False,
                "wait disabled")
        remediation = settings.get("remediation")
        require(isinstance(remediation, dict) and type(remediation.get("retries")) is int
                and remediation["retries"] == 0 and remediation.get("remediateLastFailure") is False,
                "automatic remediation enabled")
    require(spec["upgrade"].get("cleanupOnFail") is False, "failed resources would be removed")


def require_rc1_workload_images(values, images):
    def digest_reference(settings):
        if not isinstance(settings, dict):
            return None
        repository = settings.get("repository")
        digest = settings.get("digest")
        return f"{repository}@{digest}" if isinstance(repository, str) and isinstance(digest, str) else None

    driver = digest_reference(values.get("image", {}))
    pins = {"opennebula-csi": driver, "inventory-controller": driver}
    sidecars = values.get("sidecarImages", {})
    require(isinstance(sidecars, dict), "hpldb workload image settings are unverified")
    for key, name in PACKAGED_SIDECARS.items():
        if key == "snapshotter":
            continue
        pins[name] = digest_reference(sidecars.get(key, {}))
    for name, pin in pins.items():
        require(isinstance(pin, str) and IMAGE_REFERENCE.fullmatch(pin) and pin == images.get(name),
                f"hpldb planned workload image pin differs for {name}")


def require_rc1_desired_release(release, candidate, context=RC1_ROLLOUT_CONTEXT):
    require_rollout_release_identity(release, rc1=True)
    spec = release.get("spec")
    require(isinstance(spec, dict), "hpldb HelmRelease spec is missing")
    if context != RC1_ROLLOUT_CONTEXT:
        profile = candidate["rolloutProfiles"][context]
        require(hashlib.sha256(canonical_json(spec).encode()).hexdigest() == profile["helmSpecSHA256"],
                "live or planned HelmRelease spec differs from the approved target")
    require(spec.get("chart") is None and spec.get("chartRef") == RC1_CHART_REF,
            "hpldb HelmRelease must reference the staged RC1 HelmChart")
    target = spec.get("targetNamespace")
    release_name = spec.get("releaseName")
    require(target in (None, "", "kube-system") and spec.get("storageNamespace") in (None, "", "kube-system")
            and (release_name == "opennebula-csi" or (release_name in (None, "") and target in (None, ""))),
            "hpldb HelmRelease must preserve release name and target and storage namespaces")
    require(spec.get("kubeConfig") is None and spec.get("postRenderers") in (None, []),
            "hpldb HelmRelease must deploy locally without post-renderers")
    require(spec.get("valuesFrom") in (None, []), "hpldb HelmRelease must use inline Helm values")
    upgrade = spec.get("upgrade", {})
    require(isinstance(upgrade, dict) and upgrade.get("preserveValues", False) is False,
            "hpldb HelmRelease must not preserve prior release values")
    values = spec.get("values")
    require(isinstance(values, dict), "hpldb HelmRelease must use inline Helm values")
    require(all(values.get(key) in (None, "") for key in ("nameOverride", "fullnameOverride", "namespaceOverride")),
            "hpldb HelmRelease must preserve chart workload names and namespace")
    controller = values.get("controller", {})
    replicas = controller.get("replicaCount") if isinstance(controller, dict) else None
    require(type(replicas) is int and replicas == 1,
            "hpldb HelmRelease must declare controller.replicaCount: 1")
    node = values.get("node", {})
    gates = values.get("featureGates", {})
    require(isinstance(node, dict) and node.get("requireTopology") is True
            and isinstance(gates, dict) and gates.get("topologyAccessibility") is True,
            "hpldb HelmRelease must declare node.requireTopology and featureGates.topologyAccessibility")
    inventory = values.get("inventoryController")
    require(isinstance(inventory, dict) and inventory.get("enabled") is True
            and inventory.get("namespace") == "kube-system",
            "hpldb HelmRelease must enable inventoryController in kube-system")
    driver = values.get("driver", {})
    preference = driver.get("lastNodePreference", {}) if isinstance(driver, dict) else {}
    webhook = preference.get("webhook", {}) if isinstance(preference, dict) else {}
    require(isinstance(webhook, dict) and webhook.get("enabled") is False,
            "hpldb HelmRelease must declare driver.lastNodePreference.webhook.enabled: false")
    snapshotter = values.get("snapshotter")
    require(isinstance(snapshotter, dict) and snapshotter.get("enabled") is False,
            "hpldb HelmRelease must declare snapshotter.enabled: false")
    shared_env, node_env = driver.get("env"), node.get("extraEnv")
    controller_env = controller.get("extraEnv")
    for env in (shared_env, controller_env, inventory.get("extraEnv"), node_env):
        require(env is None or (isinstance(env, list) and all(
            isinstance(entry, dict) for entry in env
        )), "hpldb HelmRelease environment settings are unverified")
        require_rc1_inventory_namespace([
            {"name": RC1_INVENTORY_NAMESPACE, "value": inventory["namespace"]},
            *(env or []),
        ])
    require(not any(
        entry.get("name") in ("ONE_CSI_CEPH_BRIDGE_IDENTITIES", "ONE_CSI_FEATURE_GATES", "ONE_CSI_NODE_REQUIRE_TOPOLOGY")
        for env in (shared_env, controller_env, node_env) for entry in (env or [])
    ), "hpldb HelmRelease must use the chart settings for bridge policy and topology")
    require(not any(entry.get("name") == RC1_STRICT_NODE_BINDING for entry in shared_env or []),
            "hpldb HelmRelease must set strict node binding in node.extraEnv")
    effective_node_env = [*(shared_env or []), *(node_env or [])]
    require_rc1_node_binding_env([
        {"name": "ONE_CSI_NODE_REQUIRE_TOPOLOGY", "value": "true"},
        *effective_node_env,
    ])
    node_args = RC1_NODE_ARGS.copy()
    for extra_args in (driver.get("extraArgs"), node.get("extraArgs")):
        require(extra_args is None or isinstance(extra_args, list), "hpldb node driver arguments are unverified")
        node_args.extend(extra_args or [])
    require_rc1_node_identity(node_args, [RC1_NODE_ID_ENV, *effective_node_env])
    require_rc1_preflight(spec, candidate, context)
    require_rc1_workload_images(values, candidate["images"])
    require_preserving_helm_actions(spec)
    require(upgrade["remediation"].get("strategy", "rollback") == "rollback"
            and upgrade.get("force", False) is False, "hpldb HelmRelease must prohibit uninstall remediation and force")
    require(spec.get("waitStrategy") == {"name": "legacy"}, "hpldb HelmRelease must use the legacy wait strategy for OnDelete")
    reconcile = values.get("storageClassReconcile", {})
    require(isinstance(reconcile, dict) and reconcile.get("enabled", False) is False,
            "hpldb HelmRelease must disable the StorageClass reconcile hook")


def read_rc1_chart_source(get):
    namespace = RC1_CHART_REF["namespace"]
    return {
        "helmChart": get("-n", namespace, "get", "helmcharts.source.toolkit.fluxcd.io", RC1_CHART_REF["name"]),
        "gitRepository": get("-n", namespace, "get", "gitrepositories.source.toolkit.fluxcd.io", RC1_REPOSITORY_NAME),
    }


def require_rc1_chart_source(source, candidate):
    require(isinstance(source, dict), "hpldb staged chart source evidence is missing")
    authority = []
    for key, kind, name in (
        ("helmChart", "HelmChart", RC1_CHART_REF["name"]),
        ("gitRepository", "GitRepository", RC1_REPOSITORY_NAME),
    ):
        obj = source.get(key)
        require(isinstance(obj, dict) and obj.get("apiVersion") == "source.toolkit.fluxcd.io/v1"
                and obj.get("kind") == kind, f"hpldb {kind} identity is unverified")
        metadata, spec, status = (obj.get(field) for field in ("metadata", "spec", "status"))
        require(isinstance(metadata, dict) and (metadata.get("namespace"), metadata.get("name"))
                == (RC1_CHART_REF["namespace"], name) and nonempty_text(metadata.get("uid"))
                and not metadata.get("deletionTimestamp"), f"hpldb {kind} identity is unverified")
        require(isinstance(spec, dict) and isinstance(status, dict), f"hpldb {kind} state is unverified")
        generation, observed = metadata.get("generation"), status.get("observedGeneration")
        require(type(generation) is int and type(observed) is int and 0 < observed == generation,
                f"hpldb {kind} observed generation is unverified")
        conditions = status.get("conditions")
        require(isinstance(conditions, list) and all(isinstance(condition, dict) for condition in conditions),
                f"hpldb {kind} readiness is unverified")
        ready_conditions = [condition for condition in conditions if condition.get("type") == "Ready"]
        require(len(ready_conditions) == 1 and ready_conditions[0].get("status") == "True"
                and type(ready_conditions[0].get("observedGeneration")) is int
                and ready_conditions[0]["observedGeneration"] == observed
                and not any(condition.get("type") in ("Reconciling", "Stalled", "ArtifactOutdated")
                            and condition.get("status") == "True" for condition in conditions),
                f"hpldb {kind} readiness is unverified")
        artifact = status.get("artifact")
        require(isinstance(artifact, dict) and nonempty_text(artifact.get("revision")),
                f"hpldb {kind} artifact is unverified")
        authority.append((metadata["uid"], generation, spec))
        if key == "helmChart":
            require(spec.get("suspend", False) is False and spec.get("chart") == RC1_CHART_PATH
                    and spec.get("valuesFiles") in (None, [])
                    and spec.get("reconcileStrategy", "ChartVersion") == "ChartVersion"
                    and spec.get("sourceRef") == {"kind": "GitRepository", "name": RC1_REPOSITORY_NAME},
                    "hpldb HelmChart must reconcile the approved Pages archive with default values")
            require(artifact["revision"] == RC1_CHART_VERSION
                    and artifact.get("digest") == "sha256:" + candidate["chartArchiveSHA256"]
                    and nonempty_text(artifact.get("path")) and nonempty_text(artifact.get("url")),
                    "hpldb HelmChart artifact differs from the protected release archive")
            authority.append(tuple(artifact[field] for field in ("revision", "digest", "path", "url")))
        else:
            require(spec.get("suspend", False) is False and spec.get("url") == RC1_REPOSITORY_URL
                    and spec.get("ref") == {"branch": "gh-pages", "commit": candidate["chartPagesCommit"]},
                    "hpldb GitRepository differs from the approved Pages source")
            require(spec.get("ignore") in (None, "") and status.get("observedIgnore") in (None, "")
                    and spec.get("recurseSubmodules", False) is False
                    and status.get("observedRecurseSubmodules", False) is False
                    and all(spec.get(field) in (None, []) for field in ("include", "sparseCheckout"))
                    and all(status.get(field) in (None, []) for field in (
                        "observedInclude", "includedArtifacts", "observedSparseCheckout",
                    )), "hpldb GitRepository must use a plain Pages checkout")
            require(artifact["revision"] == "gh-pages@sha1:" + candidate["chartPagesCommit"]
                    and source["helmChart"]["status"].get("observedSourceArtifactRevision") == artifact["revision"],
                    "hpldb HelmChart source revision differs from the approved Pages commit")
    return authority


def rc1_node_placement(settings):
    selector, affinity, tolerations = (settings.get(key) for key in ("nodeSelector", "affinity", "tolerations"))
    require((selector is None or isinstance(selector, dict)) and (affinity is None or isinstance(affinity, dict))
            and (tolerations is None or isinstance(tolerations, list) and all(isinstance(t, dict) for t in tolerations)),
            "hpldb node placement is unverified")
    affinity_terms = {}
    for kind, sections in (affinity or {}).items():
        require(sections is None or isinstance(sections, dict), "hpldb node placement is unverified")
        active = {key: value for key, value in (sections or {}).items() if value not in (None, [])}
        if active:
            affinity_terms[kind] = active
    normalized = sorted(canonical_json({
        "key": t.get("key", ""), "operator": t.get("operator") or "Equal",
        "value": t.get("value", ""), "effect": t.get("effect", ""), "tolerationSeconds": t.get("tolerationSeconds"),
    }) for t in tolerations or [])
    return selector or {}, affinity_terms, normalized


def require_rc1_node_placement(values, daemonset):
    node = {"tolerations": [{"operator": "Exists"}], **values["node"]}
    require(rc1_node_placement(node) == rc1_node_placement(daemonset["spec"]["template"]["spec"]),
            "hpldb plan changes the DaemonSet node placement")


def rc1_storage_class_spec(storage_class, annotations, *, planned):
    provisioner = "csi.opennebula.io" if planned else storage_class.get("provisioner")
    reclaim = storage_class.get("reclaimPolicy")
    binding = storage_class.get("volumeBindingMode")
    expand = storage_class.get("allowVolumeExpansion")
    parameters = storage_class.get("parameters")
    topologies = storage_class.get("allowedTopologies")
    mounts = storage_class.get("mountOptions")
    require(isinstance(annotations, dict) and all(isinstance(value, str) for value in annotations.values())
            and (reclaim is None or isinstance(reclaim, str))
            and (binding is None or isinstance(binding, str)) and (expand is None or type(expand) is bool)
            and (parameters is None or isinstance(parameters, dict))
            and (topologies is None or isinstance(topologies, list)) and (mounts is None or isinstance(mounts, list)),
            "hpldb StorageClass definition is unverified")
    parameter_types = (str, int, bool) if planned else (str,)
    require(all(type(value) in parameter_types for value in (parameters or {}).values()),
            "hpldb StorageClass parameters are unverified")
    parameters = {key: canonical_json(value) if type(value) is bool else str(value)
                  for key, value in (parameters or {}).items()}
    default = any(annotations.get(key) == "true" for key in (
        "storageclass.kubernetes.io/is-default-class", "storageclass.beta.kubernetes.io/is-default-class",
    ))
    return provisioner, reclaim or "Delete", binding or "Immediate", expand is True, parameters, topologies or [], mounts or [], default


def require_rc1_storage_classes(values, census, context=RC1_ROLLOUT_CONTEXT):
    planned = values.get("storageClasses")
    require(isinstance(planned, list) and (context != RC1_ROLLOUT_CONTEXT or len(planned) == 4), "hpldb plan must retain four Helm-owned StorageClasses")
    expected = {}
    for storage_class in planned:
        name = storage_class.get("name") if isinstance(storage_class, dict) else None
        require(nonempty_text(name) and name not in expected, "hpldb planned StorageClass identity is unverified")
        expected[name] = rc1_storage_class_spec(storage_class, storage_class.get("annotations") or {}, planned=True)
    require(isinstance(census.get("items"), list) and not census.get("metadata", {}).get("continue"),
            "hpldb StorageClass census is incomplete")
    observed = {}
    for storage_class in census["items"]:
        metadata = storage_class["metadata"]
        annotations = metadata.get("annotations", {})
        if (annotations.get("meta.helm.sh/release-name"), annotations.get("meta.helm.sh/release-namespace")) != (
            "opennebula-csi", "kube-system",
        ):
            continue
        name = metadata.get("name")
        require(nonempty_text(name) and name not in observed and not metadata.get("deletionTimestamp")
                and metadata.get("labels", {}).get("app.kubernetes.io/managed-by") == "Helm",
                "hpldb Helm StorageClass ownership is unverified")
        observed[name] = rc1_storage_class_spec(storage_class, annotations, planned=False)
    require(observed.keys() == expected.keys(), "hpldb plan changes Helm-owned StorageClass membership")
    require(observed == expected, "hpldb plan changes a Helm-owned StorageClass definition")


def require_rollout_helm_release(release, candidate, *, rc1, context=RC1_ROLLOUT_CONTEXT):
    if rc1:
        require_rc1_desired_release(release, candidate, context)
        desired_exact = RC1_CHART_VERSION
    else:
        require_rollout_release_identity(release, rc1=False)
        chart = release.get("spec", {}).get("chart", {}).get("spec", {})
        desired_exact = exact_rollout_chart_pin(chart.get("version"))
    metadata = release["metadata"]
    release_status = release.get("status", {})
    history = release_status.get("history")
    require(
        isinstance(history, list) and all(
            isinstance(entry, dict) and entry.get("status") in (
                "deployed", "superseded", "failed", "uninstalled",
            )
            for entry in history
        ),
        "deployed Helm chart is unverified",
    )
    deployed = [entry for entry in history if entry.get("status") == "deployed"]
    require(
        len(deployed) == 1 and deployed[0].get("chartName") == "opennebula-csi"
        and nonempty_text(deployed[0].get("chartVersion")),
        "deployed Helm chart is unverified",
    )
    version = deployed[0]["chartVersion"]
    if not rc1:
        require_legacy_rollout_version(version, desired_exact)
    require(
        version == candidate.get("chartVersion")
        and desired_exact in (None, version),
        "Flux chart version differs",
    )
    require(
        type(metadata.get("generation")) is int
        and type(release_status.get("observedGeneration")) is int
        and release_status["observedGeneration"] == metadata["generation"],
        "current Flux HelmRelease generation is unverified",
    )
    require(
        release_status.get("lastAttemptedRevision") == version,
        "current Flux attempted chart revision differs from deployed Helm history",
    )
    config_digest = release_status.get("lastAttemptedConfigDigest")
    require(
        isinstance(config_digest, str) and OCI_DIGEST.fullmatch(config_digest)
        and deployed[0].get("configDigest") == config_digest,
        "current Flux attempted configuration differs from deployed Helm history",
    )
    revisions = [entry.get("version") for entry in history]
    require(
        all(type(revision) is int and revision > 0 for revision in revisions)
        and len(set(revisions)) == len(revisions) and deployed[0]["version"] == max(revisions),
        "latest Helm history entry is not the deployed revision",
    )
    conditions = release_status.get("conditions")
    require(isinstance(conditions, list), "current Flux HelmRelease conditions are unverified")
    current = {}
    for condition in conditions:
        require(isinstance(condition, dict) and nonempty_text(condition.get("type")),
                "current Flux HelmRelease conditions are unverified")
        kind = condition["type"]
        if kind not in ("Ready", "Reconciling", "Stalled", "Released", "TestSuccess", "Remediated"):
            continue
        generation = condition.get("observedGeneration")
        require(type(generation) is int and 0 < generation <= metadata["generation"],
                "current Flux HelmRelease conditions are unverified")
        if generation != metadata["generation"]:
            continue
        require(kind not in current and condition.get("status") in ("True", "False", "Unknown"),
                "current Flux HelmRelease conditions are unverified")
        current[kind] = condition
    ready_condition = current.get("Ready", {})
    reconciling = current.get("Reconciling", {})
    progressing = reconciling.get("status") == "True" and reconciling.get("reason") == "Progressing"
    require(
        current.get("Stalled", {}).get("status") != "True"
        and (reconciling.get("status") != "True" or progressing)
        and all(current.get(kind, {}).get("status") != "False"
                for kind in ("Released", "TestSuccess", "Remediated"))
        and ((ready_condition.get("status") == "True" and reconciling.get("status") != "True")
             or (progressing and ready_condition.get("status") in ("False", "Unknown")
                 and ready_condition.get("reason") == "Progressing")),
        "current Flux HelmRelease attempt failed, stalled, or is unverified",
    )
    return version, deployed[0]["version"], config_digest


def require_legacy_resolved_chart(release, deployed_version, get):
    release_meta = release["metadata"]
    release_status = release["status"]
    desired = release.get("spec", {}).get("chart", {}).get("spec", {})
    if exact_rollout_chart_pin(desired.get("version")) == deployed_version:
        return
    source = desired.get("sourceRef", {})
    namespace = source.get("namespace", release_meta["namespace"])
    source_name = source.get("name")
    chart_name = f'{release_meta["namespace"]}-{release_meta["name"]}'
    require(
        source.get("kind") == "HelmRepository"
        and all(isinstance(value, str) and re.fullmatch(r"[a-z0-9][a-z0-9.-]*", value)
                for value in (namespace, source_name))
        and release_status.get("helmChart") == f"{namespace}/{chart_name}",
        "current Flux chart reference is unverified",
    )
    chart = get("-n", namespace, "get", "helmcharts.source.toolkit.fluxcd.io", chart_name)
    spec = chart.get("spec", {})
    require(
        chart.get("kind") == "HelmChart"
        and (chart["metadata"].get("namespace"), chart["metadata"].get("name")) == (namespace, chart_name)
        and type(chart["metadata"].get("generation")) is int and ready(chart)
        and spec.get("chart") == desired.get("chart") == "opennebula-csi"
        and spec.get("sourceRef") == {"kind": "HelmRepository", "name": source_name}
        and all(spec.get(key, default) == desired.get(key, default) for key, default in (
            ("version", "*"), ("reconcileStrategy", "ChartVersion"), ("valuesFiles", []),
            ("ignoreMissingValuesFiles", False), ("verify", None),
        )),
        "current Flux HelmChart does not verify the desired chart spec and source",
    )
    chart_status = chart["status"]
    revision = chart_status.get("artifact", {}).get("revision")
    require_legacy_rollout_version(revision)
    require(revision == deployed_version, "current Flux-resolved chart differs from deployed Helm history")
    repository = get("-n", namespace, "get", "helmrepositories.source.toolkit.fluxcd.io", source_name)
    repository_revision = repository.get("status", {}).get("artifact", {}).get("revision")
    require(
        repository.get("kind") == "HelmRepository"
        and (repository["metadata"].get("namespace"), repository["metadata"].get("name")) == (namespace, source_name)
        and type(repository["metadata"].get("generation")) is int and ready(repository)
        and nonempty_text(repository_revision)
        and chart_status.get("observedSourceArtifactRevision") == repository_revision,
        "current Flux HelmChart source artifact is unverified",
    )


def require_rc1_rollout_scope(candidate, cluster):
    rc1 = candidate.get("chartVersion") == RC1_CHART_VERSION
    if rc1 and cluster != RC1_ROLLOUT_CONTEXT:
        from check_committed_chart import RC1_IMAGE_REFS, RC1_TREE

        profile = candidate.get("rolloutProfiles", {}).get(cluster)
        require(isinstance(profile, dict) and cluster in ("hplsvc", "bravo"),
                "OpenNebula 7.4.2 RC1 supervised rollout requires hpldb or an approved target profile")
        require(candidate.get("sourceCommit") == RC1_SOURCE_COMMIT
                and candidate.get("sourceTree") == RC1_TREE
                and candidate.get("chartArchiveSHA256") == RC1_ARCHIVE_SHA256
                and candidate.get("images", {}).get("opennebula-csi") in RC1_IMAGE_REFS,
                "rollout profile differs from the published RC1")
        names = profile.get("nodes")
        require(nonempty_text(profile.get("clusterUID"))
                and profile["clusterUID"] == candidate.get("clusterUIDs", {}).get(cluster)
                and isinstance(names, list) and all(nonempty_text(name) for name in names)
                and len(names) == len(set(names)) == TARGETS[cluster][0]
                and profile.get("previousChartVersion") == {"hplsvc": "0.6.0-rc.4", "bravo": "0.5.29"}[cluster]
                and all(isinstance(profile.get(key), str) and SHA256_HEX.fullmatch(profile[key])
                        for key in ("helmSpecSHA256", "bridgePolicySHA256", "preactivationSHA256")),
                "rollout profile conflicts with the approved target")
    return rc1


def evaluate(bundle, candidate, max_age=300, *, stable=False, public=False, restricted=False):
    """Consume serialized public API responses; absence or contradictory evidence fails closed."""
    cluster = bundle["cluster"]
    rc1 = not (stable or public or restricted) and require_rc1_rollout_scope(candidate, cluster)
    stamp = dt.datetime.fromisoformat(bundle["capturedAt"])
    require(
        stamp.tzinfo and stamp <= dt.datetime.now(dt.timezone.utc),
        "invalid readback timestamp",
    )
    if max_age is not None:
        require(
            (dt.datetime.now(dt.timezone.utc) - stamp).total_seconds() <= max_age,
            "readback expired",
        )
    require(
        bundle["candidateSHA256"]
        == hashlib.sha256(canonical_json(candidate).encode()).hexdigest(),
        "readback candidate binding differs",
    )
    require(cluster in TARGETS, "unknown target for this evidence")
    count, minor = TARGETS[cluster]
    version = bundle["kubernetesVersion"]
    if stable or rc1:
        require_rollout_minor(version, minor, public=public)
    else:
        require(version.lstrip("v").startswith(minor + "."), "unexpected Kubernetes minor")
    require(
        bundle["clusterUID"] == candidate["clusterUIDs"][cluster], "cluster UID differs"
    )
    expected_quarantine = validate_rc1_candidate(candidate, cluster) if rc1 else None
    if not rc1:
        require(SHA.fullmatch(candidate["sourceCommit"]) is not None, "invalid source commit")
    images = candidate["images"]
    resolved_aliases(images, candidate.get("resolvedImageDigests", {}))
    ds = bundle["daemonset"]
    require_not_terminating(ds, "node DaemonSet")
    require(
        ds["spec"]["updateStrategy"]["type"] == "OnDelete",
        "unexpected rollout strategy",
    )
    require(
        ds["metadata"]["generation"] == ds["status"].get("observedGeneration"),
        "stale daemonset observation",
    )
    status = ds["status"]
    require(
        all(
            status.get(k) == count
            for k in (
                "desiredNumberScheduled",
                "updatedNumberScheduled",
                "numberReady",
                "numberAvailable",
            )
        ),
        "node rollout incomplete",
    )
    require(
        status.get("numberUnavailable", 0) == 0
        and status.get("numberMisscheduled", 0) == 0,
        "unavailable or misscheduled node pods",
    )
    revisions = {r["metadata"]["name"]: r for r in bundle["revisions"]["items"]}
    expected_revision = candidate["nodeRevisions"][cluster]
    revision = revisions[ds["metadata"]["name"] + "-" + expected_revision]
    require(
        any(
            o.get("uid") == ds["metadata"]["uid"] and o.get("controller") is True
            for o in revision["metadata"].get("ownerReferences", [])
        ),
        "revision not owned by daemonset",
    )
    if rc1:
        node_pins = rollout_node_images(ds, revision, expected_revision, images)
        node_account = rc1_node_account(ds["spec"]["template"]["spec"])
        names = rc1_node_names(bundle, cluster)
        if cluster != RC1_ROLLOUT_CONTEXT:
            require(set(names) == set(candidate["rolloutProfiles"][cluster]["nodes"]),
                    "live node cohort differs from approved target")
        require_rc1_ready_nodes(bundle.get("nodeCensus"), names, require_topology=True, context=cluster)
        node_automount = require_rc1_binding_readback(bundle, ds, expected_revision, node_account, names)
    else:
        require_not_terminating(revision, "node ControllerRevision")
    strict_pods = stable or rc1
    if strict_pods:
        uids = [
            pod.get("metadata", {}).get("uid")
            for pod in bundle["nodePods"]["items"] + bundle["controlPods"]["items"]
        ]
        require(
            all(nonempty_text(uid) for uid in uids) and len(set(uids)) == len(uids),
            "stable qualification requires distinct, non-empty pod UIDs"
            if stable else "rollout requires distinct, non-empty pod UIDs",
        )
    nodes = set()
    for pod in bundle["nodePods"]["items"]:
        require(not pod["metadata"].get("deletionTimestamp"), "node pod terminating")
        require(
            any(
                o.get("uid") == ds["metadata"]["uid"] and o.get("controller") is True
                for o in pod["metadata"].get("ownerReferences", [])
            ),
            "unowned node pod",
        )
        require(
            pod["metadata"]["labels"].get("controller-revision-hash")
            == expected_revision,
            "old node revision",
        )
        require(pod["spec"]["nodeName"] not in nodes, "duplicate node pod")
        actual_images = check_pod(pod, images, candidate.get("resolvedImageDigests", {}), stable=strict_pods)
        if stable:
            require(REQUIRED_NODE_CONTAINERS <= actual_images.keys(), "required node containers missing from pod")
        if rc1:
            require(actual_images == node_pins, "node pod template differs")
            require_rc1_node_pod(pod, node_account, node_automount)
        nodes.add(pod["spec"]["nodeName"])
    require(len(nodes) == count, "eligible node coverage differs")
    if rc1:
        check_rollout_control_pods({key: bundle[key] for key in CSI_CONTROL_WORKLOADS},
                                   bundle["revisions"], bundle["replicaSets"], bundle["controlPods"], candidate)
    else:
        workloads = {}
        workload_images = {}
        for key in CSI_CONTROL_WORKLOADS:
            workload = bundle[key]
            require_not_terminating(workload, f"{key} workload")
            if key == "controller":
                current_revision = revisions.get(workload["status"].get("updateRevision"))
                if current_revision is not None:
                    require_not_terminating(current_revision, "controller ControllerRevision")
            replicas = workload["spec"].get("replicas", 1)
            if strict_pods:
                require(type(replicas) is int and replicas > 0, "workload must have positive replicas")
            require(
                workload["status"].get("observedGeneration")
                == workload["metadata"]["generation"],
                "stale workload",
            )
            ready_replicas = workload["status"].get("readyReplicas", 0)
            require(
                ready_replicas == replicas and (not strict_pods or type(ready_replicas) is int),
                "workload unready",
            )
            if strict_pods and key == "inventory":
                updated_replicas = workload["status"].get("updatedReplicas")
                require(
                    type(updated_replicas) is int and updated_replicas == replicas,
                    "inventory rollout incomplete",
                )
            uid = workload["metadata"]["uid"]
            if strict_pods:
                require(nonempty_text(uid) and uid not in workloads, "controller/inventory workload identity is ambiguous")
                workload_images[uid] = control_workload_images(workload, key, images)
            workloads[uid] = workload
        require(bundle["controlPods"]["items"], "missing controller/inventory pods")
        counts = dict.fromkeys(workloads, 0)
        replica_set_list = bundle["replicaSets"]["items"]
        replicasets = {r["metadata"]["uid"]: r for r in replica_set_list}
        for pod in bundle["controlPods"]["items"]:
            uid = control_pod_workload_uid(pod, replicasets)
            require(uid in workloads, "unowned control pod")
            if uid == bundle["controller"]["metadata"]["uid"]:
                require(
                    pod["metadata"]["labels"].get("controller-revision-hash")
                    == bundle["controller"]["status"]["updateRevision"],
                    "old controller revision",
                )
            elif public:
                require("labels" not in pod["metadata"], "inventory pod contains an unapproved field")
            if strict_pods:
                require(not pod["metadata"].get("deletionTimestamp"), "pod terminating")
            actual_images = check_pod(pod, images, candidate.get("resolvedImageDigests", {}), stable=strict_pods)
            if strict_pods:
                expected_images = workload_images[uid]
            else:
                containers = containers_by_name(workloads[uid]["spec"]["template"]["spec"]["containers"], strict=False)
                expected_images = {name: container["image"] for name, container in containers.items()}
            require(actual_images == expected_images, "control pod template differs")
            counts[uid] += 1
        require(
            all(
                counts[uid] == workload["spec"].get("replicas", 1)
                for uid, workload in workloads.items()
            ),
            "controller/inventory pod coverage differs",
        )
    require(
        ready(bundle["helmRelease"]) and ready(bundle["kustomization"]),
        "Flux objects not Ready at current generation",
    )
    if rc1:
        require_rollout_helm_release(bundle["helmRelease"], candidate, rc1=True, context=bundle["cluster"])
        require_rc1_chart_source(bundle.get("chartSource"), candidate)
    else:
        if not (stable or public or restricted):
            release = bundle["helmRelease"]
            desired = release.get("spec", {}).get("chart", {}).get("spec", {}).get("version")
            require_legacy_rollout_version(
                exact_rollout_chart_pin(desired),
                *(entry.get("chartVersion") for entry in release["status"].get("history", [])
                  if entry.get("status") == "deployed"),
            )
        require(
            bundle["helmRelease"]["status"].get("lastAttemptedRevision")
            == candidate["chartVersion"],
            "Flux chart version differs",
        )
    require(
        bundle["registrationVerified"] is True and bundle["readWriteVerified"] is True,
        "registration/read-write receipts missing",
    )
    if restricted or rc1:
        if restricted and not rc1:
            expected_quarantine = recorded_quarantine(candidate, cluster)
        observed_inventory = bundle.get("quarantineExceptions")
        require(isinstance(observed_inventory, list), "recorded quarantine inventories are required")
        matches = canonical_json(observed_inventory) == canonical_json(expected_quarantine)
    else:
        matches = bundle["quarantineExceptions"] == candidate["quarantineExceptions"][cluster]
    require(matches, "quarantine exception inventory changed")
    return {
        "cluster": cluster,
        "nodes": sorted(nodes),
        "sourceCommit": candidate["sourceCommit"],
        "ready": True,
    }


def pinned_digest(reference):
    """The complete terminal OCI digest of a candidate `repo@sha256:...` reference."""
    require(
        isinstance(reference, str) and IMAGE_REFERENCE.fullmatch(reference) is not None,
        "candidate image is not pinned to a complete digest",
    )
    return reference.rsplit("@", 1)[1]


def runtime_digest(image_id):
    """The complete terminal digest of a runtime imageID; unknown forms fail closed."""
    match = (
        RUNTIME_IMAGE_ID.fullmatch(image_id) if isinstance(image_id, str) else None
    )
    require(match is not None, "unknown or ambiguous runtime image ID")
    return match.group(1)


def resolved_aliases(images, resolved):
    """Validate `resolvedImageDigests`: candidate image -> platform manifest digests.

    An alias is a complete sha256 digest that one candidate image legitimately
    resolves to (for example the platform manifest of a pinned index). Blank,
    partial, duplicate, foreign or pinned digests are rejected as aliases.
    """
    require(isinstance(images, dict) and images, "candidate images missing")
    pinned = {}
    for reference in images.values():
        digest = pinned_digest(reference)
        pinned[reference] = digest
    pinned_digests = set(pinned.values())
    require(isinstance(resolved, dict), "resolvedImageDigests must map images to digests")
    owner = {}
    for reference, aliases in resolved.items():
        require(reference in pinned, "resolvedImageDigests names a non-candidate image")
        require(
            isinstance(aliases, list) and aliases,
            "resolvedImageDigests entries must be non-empty digest lists",
        )
        require(
            all(
                isinstance(alias, str) and OCI_DIGEST.fullmatch(alias)
                for alias in aliases
            ),
            "resolved digest is not a complete sha256 digest",
        )
        require(len(set(aliases)) == len(aliases), "duplicate resolved digest")
        for alias in aliases:
            require(alias not in pinned_digests, "resolved digest is a candidate image's pinned digest")
            require(
                owner.setdefault(alias, reference) == reference,
                "resolved digest is claimed by more than one candidate image",
            )
    return {ref: {digest, *resolved.get(ref, [])} for ref, digest in pinned.items()}


def containers_by_name(containers, *, strict=True):
    if strict:
        require(isinstance(containers, list) and containers, "container list missing")
    named = {}
    for container in containers:
        if strict:
            require(
                isinstance(container, dict) and isinstance(container.get("name"), str) and container["name"],
                "container name missing",
            )
        name = container["name"]
        require(name not in named, "duplicate container name")
        named[name] = container
    return named


def pod_containers(pod, *, strict=True):
    declared = containers_by_name(pod.get("spec", {}).get("containers"), strict=strict)
    observed = containers_by_name(pod.get("status", {}).get("containerStatuses", []), strict=strict)
    require(
        declared.keys() == observed.keys() if strict else declared.keys() <= observed.keys(),
        "pod container status coverage differs",
    )
    return declared, observed


def pod_ready_conditions(pod):
    return [
        condition
        for condition in pod.get("status", {}).get("conditions", [])
        if condition.get("type") == "Ready"
    ]


def pod_condition_ready(pod):
    return [condition.get("status") for condition in pod_ready_conditions(pod)] == ["True"]


def check_pod(pod, images, resolved, *, stable=False):
    require(pod.get("status", {}).get("phase") == "Running", "pod not Running")
    if stable:
        require(pod_condition_ready(pod), "pod Ready condition is not True")
    containers, statuses = pod_containers(pod, strict=stable)
    accepted = resolved_aliases(images, resolved)
    pod_images = {name: container["image"] for name, container in containers.items()}
    for name, image in pod_images.items():
        require(
            name in images and image == images[name],
            "pod image reference differs",
        )
        actual = statuses[name]
        require(actual.get("ready") is True, "container not ready")
        digest = runtime_digest(actual.get("imageID"))
        require(
            digest in accepted[images[name]],
            "container not ready at candidate digest",
        )
    return pod_images


def require_candidate_target(candidate, provider):
    """A candidate that names its OpenNebula patch accepts native evidence from that patch only."""
    try:
        release = parse_candidate_chart_version(candidate["chartVersion"])
    except (TypeError, ValueError):
        raise EvidenceError("candidate chart version is not a release candidate version") from None
    require(
        release.matches_provider(provider),
        "native provider patch differs from the candidate target",
    )


def nonempty_text(value):
    return isinstance(value, str) and bool(value.strip())


def is_absolute_uri(value):
    if not isinstance(value, str):
        return False
    if value[:5].lower() == "file:":
        return FILE_ARTIFACT_URI.fullmatch(value) is not None
    match = ARTIFACT_URI.fullmatch(value)
    if match is None:
        return False
    if match["scheme"].lower() in ("http", "https") and match["host"] is None:
        return False
    if match["ipv6"] is not None:
        try:
            IPv6Address(match["ipv6"])
        except ValueError:
            return False
    port = (match["port"] or "0").lstrip("0") or "0"
    return len(port) <= 5 and int(port) <= 65535


def require_rc1_native_readback(bundle, candidate, captured, end, public):
    completed = dt.datetime.fromisoformat(bundle["captureCompletedAt"])
    require(completed.tzinfo and captured <= completed <= end,
            "final readback completion is outside observation window")
    inventory = bundle["inventory"]
    uid = inventory["metadata"]["uid"]
    if public:
        require(bundle["chartArchiveSHA256"] == RC1_ARCHIVE_SHA256,
                "deployed chart differs from published RC1")
        current = bundle["inventoryReplicaSetUID"]
    else:
        require_rc1_rollout_scope(candidate, bundle["cluster"])
        require(candidate["chartArchiveSHA256"] == RC1_ARCHIVE_SHA256,
                "approved chart differs from published RC1")
        require_rollout_helm_release(bundle["helmRelease"], candidate, rc1=True, context=bundle["cluster"])
        require_rc1_chart_source(bundle["chartSource"], candidate)

        def template(workload):
            value = copy.deepcopy(workload["spec"]["template"])
            value.get("metadata", {}).get("labels", {}).pop("pod-template-hash", None)
            return value

        current_sets = [
            rs for rs in bundle["replicaSets"]["items"]
            if not rs["metadata"].get("deletionTimestamp")
            and any(o.get("uid") == uid and o.get("controller") is True
                    for o in rs["metadata"].get("ownerReferences", []))
            and template(rs) == template(inventory)
        ]
        require(len(current_sets) == 1, "current inventory ReplicaSet is ambiguous")
        current = current_sets[0]["metadata"]["uid"]
    replicasets = {rs["metadata"]["uid"]: rs for rs in bundle["replicaSets"]["items"]}
    require(current in replicasets and nonempty_text(current), "current inventory ReplicaSet is missing")
    for pod in bundle["controlPods"]["items"]:
        if control_pod_workload_uid(pod, replicasets) == uid:
            owners = [o["uid"] for o in pod["metadata"].get("ownerReferences", []) if o.get("controller") is True]
            require(owners == [current], "inventory pod belongs to an old ReplicaSet")
    return current


def validate_receipt(receipt, candidate, stable=False, public=False):
    """Validate a restricted receipt, or (public=True) an allowlisted projection.

    Callers of the public form must first run qualification_projection.check.
    """
    require(
        receipt["kind"]
        == (
            "OpenNebulaNativeQualificationProjection/v1"
            if public
            else "OpenNebulaNativeQualification/v1"
        ),
        "not native qualification evidence"
        if not public
        else "not a public native qualification projection",
    )
    require(
        receipt["sourceCommit"] == candidate["sourceCommit"], "source custody differs"
    )
    images = candidate["images"]
    require(receipt["images"] == images, "image custody differs")
    stable = stable or public
    if stable:
        require(
            PACKAGED_IMAGE_NAMES <= images.keys(),
            "candidate is missing packaged image pins",
        )
        require_shared_driver_image(images)
    require(
        SHA.fullmatch(candidate["sourceTree"]) is not None
        and receipt["sourceTree"] == candidate["sourceTree"],
        "tree custody differs",
    )
    if public:
        # Approval and every restricted detail are bound through these hashes.
        require(
            all(
                re.fullmatch(r"[0-9a-f]{64}", str(receipt.get(key, "")))
                for key in ("restrictedEvidenceSHA256", "restrictedCandidateSHA256")
            ),
            "restricted evidence binding missing",
        )
    else:
        approval = receipt.get("approval")
        require(
            isinstance(approval, dict)
            and all(nonempty_text(approval.get(key)) for key in ("operator", "changeReference")),
            "trusted operator approval is missing or invalid",
        )
    require(
        receipt["candidateSHA256"]
        == hashlib.sha256(canonical_json(candidate).encode()).hexdigest(),
        "candidate digest differs",
    )
    provider = receipt["providerVersion"]
    require(
        isinstance(provider, str) and OPENNEBULA_74_PROVIDER_VERSION.fullmatch(provider),
        "unsupported provider: expected exact OpenNebula 7.4 patch",
    )
    require_candidate_target(candidate, provider)
    clusters = TARGETS if stable else ("hpldb",)
    if stable:
        require(set(receipt["clusters"]) == set(TARGETS), "stable qualification target set differs")
        cluster_uids = candidate.get("clusterUIDs")
        message = "stable qualification requires distinct, non-empty cluster UIDs"
        require(isinstance(cluster_uids, dict), message)
        uids = [cluster_uids.get(cluster) for cluster in clusters]
        require(all(nonempty_text(uid) for uid in uids) and len(set(uids)) == len(uids), message)
    previous_end = None
    for cluster in clusters:
        result = receipt["clusters"][cluster]
        require(result["result"] == "passed", "native qualification failed")
        begin = dt.datetime.fromisoformat(result["observationStartedAt"])
        end = dt.datetime.fromisoformat(result["observationEndedAt"])
        require(
            begin.tzinfo and end.tzinfo and (end - begin).total_seconds() >= 86400,
            "24-hour observation incomplete",
        )
        require(end <= dt.datetime.now(dt.timezone.utc), "future observation")
        require(
            previous_end is None or begin >= previous_end, "qualification order differs"
        )
        previous_end = end
        require(result["disposableVolumesOnly"] is True, "non-disposable qualification")
        captured = dt.datetime.fromisoformat(result["readback"]["capturedAt"])
        require(
            begin <= captured <= end and (end - captured).total_seconds() <= 300,
            "final readback is outside observation end",
        )
        require(result["readback"]["cluster"] == cluster, "readback cluster differs")
        evaluate(result["readback"], candidate, max_age=None, stable=stable, public=public, restricted=not public)
        if stable and candidate["sourceCommit"] == RC1_SOURCE_COMMIT:
            require_rc1_native_readback(result["readback"], candidate, captured, end, public)
        for gate in NATIVE_GATES:
            evidence = result["tests"].get(gate, {})
            message = "missing or invalid captured native test evidence: " + gate
            require(isinstance(evidence, dict) and evidence.get("result") == "passed", message)
            if public:
                require(
                    all(evidence.get(field) for field in ("commandsSHA256", "backendReceiptsSHA256", "artifactURISHA256")),
                    message,
                )
                continue
            commands = evidence.get("commands")
            backend_hash = evidence.get("backendReceiptsSHA256")
            uri = evidence.get("artifactURI")
            require(
                isinstance(commands, list) and commands and all(nonempty_text(command) for command in commands)
                and isinstance(backend_hash, str) and SHA256_HEX.fullmatch(backend_hash)
                and is_absolute_uri(uri),
                message,
            )
    return True


def collect(context, candidate=None, *, native=False):
    require(context in TARGETS, "unknown target")
    rc1 = not native and candidate is not None and require_rc1_rollout_scope(candidate, context)
    if rc1:
        validate_rc1_candidate(candidate, context)

    def kc(*args):
        return subprocess.check_output(
            ["rtk", "proxy", "kc", context, "--request-timeout=15s", *args],
            text=True, timeout=20,
        )

    def get(*args):
        return strict_json_loads(kc(*args, "-o", "json"))

    captured_at = dt.datetime.now(dt.timezone.utc).isoformat()
    ns = get("get", "namespace", "kube-system")
    if rc1:
        uid = ns["metadata"]["uid"]
        require(
            candidate and nonempty_text(uid) and uid == candidate["clusterUIDs"].get(context),
            "wrong live cluster",
        )
    bundle = {
        "capturedAt": captured_at,
        "candidateSHA256": hashlib.sha256(canonical_json(candidate).encode()).hexdigest()
        if candidate
        else None,
        "cluster": context,
        "clusterUID": ns["metadata"]["uid"],
        "kubernetesVersion": get("version")["serverVersion"]["gitVersion"],
        "daemonset": get(
            "-n", "kube-system", "get", "daemonset", "opennebula-csi-node"
        ),
        **{key: get(*query) for key, query in CSI_CONTROL_WORKLOADS.items()},
        "revisions": get(*CSI_REVISIONS),
        "replicaSets": get(*CSI_CONTROL_REPLICA_SETS),
        "nodePods": get(
            "-n",
            "kube-system",
            "get",
            "pods",
            "-l",
            "app.kubernetes.io/instance=opennebula-csi,app.kubernetes.io/component=node",
        ),
        "controlPods": get(*(CSI_ROLLOUT_PODS if rc1 else CSI_CONTROL_PODS)),
        "helmRelease": get(*CSI_HELM_RELEASE),
        "kustomization": get(
            "-n", "flux-system", "get", "kustomization", "infra-opennebula-csi"
        ),
        "registrationVerified": False,
        "readWriteVerified": False,
        "quarantineExceptions": None,
    }
    if rc1:
        require_rollout_minor(bundle["kubernetesVersion"], TARGETS[context][1])
        require_rollout_helm_release(bundle["helmRelease"], candidate, rc1=True, context=bundle["cluster"])
        bundle["chartSource"] = read_rc1_chart_source(get)
        require_rc1_chart_source(bundle["chartSource"], candidate)
        census = bundle["controlPods"]
        _, controls = rc1_rollout_pods(census, bundle["controller"])
        require_rc1_single_controller(bundle["controller"], controls)
        bundle["controlPods"] = {**census, "items": controls}
        ds = bundle["daemonset"]
        revision = candidate["nodeRevisions"][context]
        matches = [r for r in bundle["revisions"]["items"]
                   if r["metadata"]["name"] == ds["metadata"]["name"] + "-" + revision]
        require(len(matches) == 1, "hpldb node ControllerRevision is unverified")
        rollout_node_images(ds, matches[0], revision, candidate["images"])
        account = rc1_node_account(ds["spec"]["template"]["spec"])
        names = rc1_node_names(bundle, context)
        proof = rc1_binding_authority(kc, get, ds, revision, account, names)
        for pod in bundle["nodePods"]["items"]:
            require_rc1_node_pod(pod, account, proof["serviceAccountAutomount"])
        bundle["cephfsNodeBindingAuthority"] = proof
        census = read_rc1_node_census(kc)
        require_rc1_ready_nodes(census, names, require_topology=True, context=context)
        bundle["nodeCensus"] = census
    if native and candidate and candidate.get("sourceCommit") == RC1_SOURCE_COMMIT:
        bundle["chartSource"] = read_rc1_chart_source(get)
        bundle["captureCompletedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
    return bundle


def write_projection_pair(outputs):
    with ExitStack() as stack:
        staged = []
        for destination, data in outputs:
            directory = stack.enter_context(
                tempfile.TemporaryDirectory(dir=destination.parent)
            )
            temporary = Path(directory) / "projection.json"
            temporary.write_bytes(data)
            staged.append((temporary, destination))
        if any(os.path.lexists(destination) for _, destination in staged):
            raise FileExistsError
        created = []
        try:
            for temporary, destination in staged:
                os.link(temporary, destination)
                created.append(destination)
        except BaseException:
            for destination in reversed(created):
                destination.unlink()
            raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    c = sub.add_parser("collect")
    c.add_argument("--context", choices=TARGETS, required=True)
    c.add_argument("--candidate", type=Path, required=True)
    c.add_argument("--native", action="store_true", help="collect private readback for native qualification")
    for command in ("check", "qualify", "project", "summary", "attest"):
        c = sub.add_parser(command)
        c.add_argument("--candidate", type=Path, required=True)
        c.add_argument("--evidence", type=Path, required=True)
        if command == "qualify":
            c.add_argument("--stable", action="store_true")
            c.add_argument(
                "--public",
                action="store_true",
                help="require an allowlisted projection (the only publishable form)",
            )
            c.add_argument("--approval-file", type=Path)
            c.add_argument("--dispatch-ref", help="emit size-checked workflow inputs for this ref")
        if command == "project":
            c.add_argument("--candidate-output", type=Path, required=True)
            c.add_argument("--evidence-output", type=Path, required=True)
        if command == "summary":
            c.add_argument("--qualification-run", required=True)
        if command == "attest":
            c.add_argument("--dispatch-ref", required=True)
            c.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "collect":
        print(
            json.dumps(
                collect(args.context, strict_json_loads(args.candidate.read_bytes()), native=args.native), indent=2
            )
        )
        return
    public = args.command in ("project", "summary", "attest") or getattr(args, "public", False)
    if not public:
        require(
            getattr(args, "approval_file", None) is None,
            "qualification approval hashes apply to --public projections",
        )
        require(getattr(args, "dispatch_ref", None) is None, "qualification dispatch requires --public")
        candidate = strict_json_loads(args.candidate.read_bytes())
        evidence = strict_json_loads(args.evidence.read_bytes())
        if args.command == "check":
            result = evaluate(evidence, candidate)
        else:
            try:
                result = validate_receipt(evidence, candidate, args.stable)
            except EvidenceError as exc:
                parser.exit(1, f"{exc}\n")
        print(json.dumps(result))
        return
    import qualification_projection as qp

    # Publishable path: report only validator messages, never input values.
    try:
        if args.command == "attest":
            from release_attestation import build

            data = build(args.evidence.read_bytes(), strict_json_loads(args.candidate.read_bytes()), args.dispatch_ref)
            write_projection_pair(((args.output, data),))
            print(hashlib.sha256(data).hexdigest())
        elif args.command == "project":
            projected_candidate, projected = qp.project(
                args.evidence.read_bytes(), strict_json_loads(args.candidate.read_bytes())
            )
            candidate_bytes = canonical_json(projected_candidate).encode()
            projection_bytes = canonical_json(projected).encode()
            write_projection_pair(
                (
                    (args.candidate_output, candidate_bytes),
                    (args.evidence_output, projection_bytes),
                )
            )
            print(json.dumps({
                "restricted_evidence_sha256": projected["restrictedEvidenceSHA256"],
                "projection_sha256": hashlib.sha256(projection_bytes).hexdigest(),
            }))
        elif args.command == "summary":
            result = qp.summary(
                args.evidence.read_bytes(), args.candidate.read_bytes(), args.qualification_run
            )
            print(json.dumps(result, indent=2, sort_keys=True))
        else:
            require(args.approval_file is not None, "public qualification requires --approval-file")
            receipt_bytes = args.evidence.read_bytes()
            candidate_bytes = args.candidate.read_bytes()
            receipt, _ = qp.load_public(
                receipt_bytes, candidate_bytes, approval_bytes=args.approval_file.read_bytes(),
            )
            if args.dispatch_ref is None:
                print("true")
            else:
                inputs = qp.checked_dispatch_inputs(
                    args.dispatch_ref, candidate_bytes, receipt_bytes, receipt["restrictedEvidenceSHA256"],
                )
                print(canonical_json(inputs))
    except EvidenceError as exc:
        parser.exit(1, f"{exc}\n")
    except FileExistsError:
        parser.exit(1, "refusing to replace existing projection output\n")
    except (
        ValueError, KeyError, TypeError, AttributeError, IndexError,
        OSError, RecursionError, OverflowError,
    ):
        parser.exit(1, "malformed qualification evidence\n")


if __name__ == "__main__":
    main()
