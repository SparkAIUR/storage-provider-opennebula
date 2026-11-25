#!/usr/bin/env python3
"""Supervise one approved OnDelete node replacement. Dry-run unless --execute is supplied.
Consumer shutdown and mount/process inspection are operator-owned. No forced cleanup or retry.
"""

import argparse
import datetime as dt
import hashlib
import json
import re
import subprocess
import time
from pathlib import Path
from evidence_input import EvidenceError, canonical_json, require, strict_json_loads
from upgrade_evidence import (
    IMAGE_REFERENCE, ROLLOUT_TARGETS, SHA256_HEX, check_pod, containers_by_name, nonempty_text,
    pod_containers, resolved_aliases, rollout_node_images,
    validate_hplzdev_candidate,
    CSI_CONTROL_WORKLOADS, CSI_HELM_RELEASE, HPLZDEV_CHART_VERSION, control_workload_images,
    require_legacy_resolved_chart, require_rollout_helm_release, require_rollout_minor,
)


def validate_drain(receipt, candidate, context, node, uid, now):
    lab = context == "hplzdev"
    require(receipt["kind"] == "OpenNebulaFuseDrain/v1", "wrong drain receipt")
    require(
        receipt["cluster"] == context
        and receipt["clusterUID"] == candidate["clusterUIDs"][context],
        "cluster identity differs",
    )
    require(
        receipt["node"] == node and receipt["nodePodUID"] == uid,
        "node/pod identity differs",
    )
    digest = hashlib.sha256(canonical_json(candidate).encode()).hexdigest()
    require(receipt["candidateSHA256"] == digest, "candidate changed since approval")
    stamp = dt.datetime.fromisoformat(receipt["verifiedAt"])
    require(
        stamp.tzinfo and 0 <= (now - stamp).total_seconds() <= 300,
        "mount/process evidence expired",
    )
    require(
        receipt["operatorApproval"] == f"replace {context}/{node}/{uid}",
        "explicit one-node approval missing",
    )
    for key in (
        "hostMountNamespace",
        "pluginMountNamespace",
        "consumerMountNamespaces",
    ):
        evidence = receipt["inspections"][key]
        require(
            evidence["remainingFuseMounts"] == []
            and evidence["remainingFuseProcesses"] == [],
            "FUSE references remain",
        )
        command, digest, ids = (evidence[field] for field in ("command", "outputSHA256", "namespaceIDs"))
        require(command and digest and ids, "mount/process inspection missing")
        if lab:
            require(
                nonempty_text(command)
                and isinstance(digest, str) and SHA256_HEX.fullmatch(digest)
                and isinstance(ids, list) and all(nonempty_text(ns) for ns in ids),
                "mount/process inspection malformed",
            )
    require(
        receipt["kernelMountsPreserved"] is True and receipt["vmAttachmentsPreserved"] is True,
        "kernel mounts/VM attachments not preserved",
    )
    require(
        isinstance(receipt["consumerPods"], list) if lab else receipt["consumerPods"] is not None,
        "named FUSE consumer inventory missing",
    )
    if lab:
        require(receipt.get("rolloutInputsFrozen") is True, "operator rollout input freeze confirmation missing")
        for consumer in receipt["consumerPods"]:
            control = consumer.get("controller") if isinstance(consumer, dict) else None
            require(
                isinstance(control, dict)
                and control.get("kind") in ("Deployment", "StatefulSet")
                and all(nonempty_text(consumer.get(key)) for key in ("namespace", "uid", "selectorKey", "selectorValue"))
                and all(nonempty_text(value) and re.fullmatch(r"[a-z0-9][a-z0-9.\-]*", value)
                        for value in (consumer.get("namespace"), control.get("name")))
                and nonempty_text(control.get("uid")),
                "named FUSE consumer requires an exact supported controller hold",
            )
    return True


def pod_ready(pod):
    status = pod.get("status", {})
    if status.get("phase") != "Running" or pod["metadata"].get("deletionTimestamp"):
        return False
    try:
        _, statuses = pod_containers(pod)
    except EvidenceError:
        return False
    return (
        any(
            c.get("type") == "Ready" and c.get("status") == "True"
            for c in status.get("conditions", [])
        )
        and all(c.get("ready") is True for c in statuses.values())
    )


def validate_approved_node(node, receipt, *, lab):
    require(
        (not lab or nonempty_text(node["metadata"]["uid"]))
        and node["metadata"]["uid"] == receipt["nodeUID"]
        and node["metadata"]["name"] == receipt["node"],
        "node UID differs",
    )
    if lab:
        require(not node["metadata"].get("deletionTimestamp"), "approved node is terminating")
    require(
        node["spec"].get("unschedulable") is True, "node must be cordoned before drain"
    )
    require(
        any(
            c.get("type") == "Ready" and c.get("status") == "True"
            for c in node["status"].get("conditions", [])
        ),
        "node not Ready",
    )


def pod_owned_by(pod, uid):
    return any(
        o.get("uid") == uid and o.get("controller") is True
        for o in pod["metadata"].get("ownerReferences", [])
    )


def validate_original_pod(pod, receipt, revision, *, lab):
    require(
        (not lab or nonempty_text(pod["metadata"]["uid"]))
        and pod["metadata"]["uid"] == receipt["nodePodUID"]
        and pod["spec"]["nodeName"] == receipt["node"],
        "node pod changed",
    )
    old_revision = pod["metadata"]["labels"].get("controller-revision-hash")
    if lab:
        require(nonempty_text(old_revision), "old node revision missing")
    require(old_revision != revision, "node already upgraded")


def validate_peer_readiness(ds, pods, context):
    count = ROLLOUT_TARGETS[context][0]
    lab = context == "hplzdev"
    require(
        all(
            ds["status"].get(k) == count
            for k in ("desiredNumberScheduled", "numberReady", "numberAvailable")
        )
        and (
            not lab or ds["status"].get("numberMisscheduled", 0) == ds["status"].get("numberUnavailable", 0) == 0
        ),
        "another node unavailable",
    )
    require(
        len(pods) == count and len({p["spec"]["nodeName"] for p in pods}) == count,
        "eligible pod coverage differs",
    )
    for pod in pods:
        require(
            pod_ready(pod), "another node unavailable or incomplete container readiness"
        )
        require(pod_owned_by(pod, ds["metadata"]["uid"]), "unowned node pod")


def validate_live(ds, pods, node, receipt, candidate, context):
    lab = context == "hplzdev"
    validate_approved_node(node, receipt, lab=lab)
    require(
        ds["spec"]["updateStrategy"]["type"] == "OnDelete", "wrong live update strategy"
    )
    require(
        ds["status"].get("observedGeneration") == ds["metadata"]["generation"],
        "stale daemonset",
    )
    validate_peer_readiness(ds, pods, context)
    containers = containers_by_name(ds["spec"]["template"]["spec"]["containers"])
    for name, container in containers.items():
        require(
            IMAGE_REFERENCE.fullmatch(container["image"])
            and container["image"] == candidate["images"].get(name),
            "template candidate differs",
        )
    matching = [p for p in pods if p["spec"]["nodeName"] == node["metadata"]["name"]]
    require(len(matching) == 1, "node pod ambiguous")
    pod = matching[0]
    validate_original_pod(pod, receipt, candidate["nodeRevisions"][context], lab=lab)
    return pod


def replacement_ready(pods, old_uid, ds_uid, node, revision, candidate, node_pins=None):
    require(all(p["metadata"]["uid"] != old_uid for p in pods), "old node pod remains")
    matching = [p for p in pods if p["spec"]["nodeName"] == node]
    require(len(matching) == 1 and pod_ready(matching[0]), "replacement not ready")
    pod = matching[0]
    require(pod_owned_by(pod, ds_uid), "replacement unowned")
    require(
        pod["metadata"]["labels"].get("controller-revision-hash") == revision,
        "replacement revision differs",
    )
    observed = check_pod(
        pod, candidate["images"], candidate.get("resolvedImageDigests", {}),
        stable=node_pins is not None,
    )
    uid = pod["metadata"]["uid"]
    if node_pins is not None:
        require(observed == node_pins and nonempty_text(uid), "replacement template or UID differs")
    return pod


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--context", choices=ROLLOUT_TARGETS, required=True)
    p.add_argument("--node", required=True)
    p.add_argument("--candidate", type=Path, required=True)
    p.add_argument("--drain", type=Path, required=True)
    p.add_argument("--execute", action="store_true")
    args = p.parse_args()
    candidate = strict_json_loads(args.candidate.read_bytes())
    lab = args.context == "hplzdev"
    require(
        lab or candidate.get("chartVersion") != HPLZDEV_CHART_VERSION,
        "OpenNebula 7.4.2 RC1 supervised rollout requires hplzdev",
    )
    if lab:
        validate_hplzdev_candidate(candidate)
    resolved_aliases(candidate["images"], candidate.get("resolvedImageDigests", {}))
    receipt = strict_json_loads(args.drain.read_bytes())

    def kc(*words):
        return subprocess.check_output(
            ["rtk", "proxy", "kc", args.context, "--request-timeout=15s", *words],
            text=True,
            timeout=20,
        )

    def get(*words):
        return strict_json_loads(kc(*words, "-o", "json"))

    ns = get("get", "ns", "kube-system")
    require(
        (not lab or nonempty_text(ns["metadata"]["uid"]))
        and ns["metadata"]["uid"] == candidate["clusterUIDs"][args.context],
        "wrong live cluster",
    )
    selector = (
        "app.kubernetes.io/component=node,app.kubernetes.io/instance=opennebula-csi"
    )

    revision_hash = candidate["nodeRevisions"][args.context]

    def daemonset_evidence():
        ds = get("-n", "kube-system", "get", "ds", "opennebula-csi-node")
        pins = None
        if lab:
            require(ds["spec"]["updateStrategy"]["type"] == "OnDelete", "wrong live update strategy")
            require(nonempty_text(revision_hash), "candidate revision missing")
            revision = get(
                "-n", "kube-system", "get", "controllerrevision",
                ds["metadata"]["name"] + "-" + revision_hash,
            )
            pins = rollout_node_images(ds, revision, revision_hash, candidate["images"])
        return ds, pins

    def live():
        ds, pins = daemonset_evidence()
        pods = get("-n", "kube-system", "get", "pods", "-l", selector)["items"]
        node = get("get", "node", args.node)
        return ds, validate_live(ds, pods, node, receipt, candidate, args.context), pins

    def lab_node_authority(expected_ds, phase):
        observed, pins = daemonset_evidence()
        require(
            observed["metadata"]["uid"] == expected_ds["metadata"]["uid"]
            and observed["spec"] == expected_ds["spec"]
            and observed["status"].get("observedGeneration") == observed["metadata"]["generation"],
            f"daemonset changed during {phase}",
        )
        try:
            node = get("get", "node", args.node)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            raise EvidenceError(f"cannot verify approved node during {phase}") from None
        validate_approved_node(node, receipt, lab=True)
        return observed, pins

    frozen_authority = None

    def lab_authority(expected_ds, phase):
        nonlocal frozen_authority
        inputs = []
        for key, query in CSI_CONTROL_WORKLOADS.items():
            workload = get(*query)
            control_workload_images(workload, key, candidate["images"])
            inputs.append(workload)
        release = get(*CSI_HELM_RELEASE)
        require_rollout_helm_release(release, candidate, lab=True)
        observed_ds, pins = lab_node_authority(expected_ds, phase)
        inputs.extend((release, observed_ds))
        authority = []
        for resource in inputs:
            metadata = resource["metadata"]
            uid, generation = metadata.get("uid"), metadata.get("generation")
            require(nonempty_text(uid) and type(generation) is int and not metadata.get("deletionTimestamp"),
                    f"rollout input identity is unverified during {phase}")
            authority.append((uid, generation, resource["spec"]))
        if frozen_authority is None:
            frozen_authority = authority
        require(authority == frozen_authority, f"rollout inputs changed during {phase}")
        return observed_ds, pins

    def read_same_pod(previous):
        name = previous["metadata"]["name"]
        observed = get("-n", "kube-system", "get", "pod", name)
        require(
            observed["metadata"]["name"] == name
            and observed["metadata"]["uid"] == previous["metadata"]["uid"],
            "node pod changed during final read",
        )
        return observed

    def validate_consumers_absent():
        namespaces = {}
        for consumer in receipt["consumerPods"]:
            namespace = consumer["namespace"]
            if namespace not in namespaces:
                namespaces[namespace] = get("-n", namespace, "get", "pods")["items"]
            pods = namespaces[namespace]
            require(
                all(p["metadata"]["uid"] != consumer["uid"] for p in pods),
                "consumer still running",
            )
            require(
                all(
                    p["spec"].get("nodeName") != args.node
                    or p["metadata"].get("labels", {}).get(consumer["selectorKey"])
                    != consumer["selectorValue"]
                    for p in pods
                ),
                "consumer replacement on node",
            )

    def consumer_holds():
        controls = {}
        for consumer in receipt["consumerPods"]:
            controller = consumer["controller"]
            identity = (consumer["namespace"], controller["kind"], controller["name"])
            if identity not in controls:
                controls[identity] = get("-n", identity[0], "get", identity[1].lower(), identity[2])
            workload = controls[identity]
            meta = workload["metadata"]
            spec = workload.get("spec", {})
            state = workload.get("status", {})
            selector_key, selector_value = consumer["selectorKey"], consumer["selectorValue"]
            require(
                workload.get("apiVersion") == "apps/v1" and workload.get("kind") == identity[1]
                and (meta.get("namespace"), meta.get("name"), meta.get("uid")) == (identity[0], identity[2], controller["uid"])
                and not meta.get("deletionTimestamp") and nonempty_text(meta.get("resourceVersion"))
                and spec.get("selector", {}).get("matchLabels", {}).get(selector_key) == selector_value
                and spec.get("template", {}).get("metadata", {}).get("labels", {}).get(selector_key) == selector_value,
                "FUSE consumer controller identity or selector differs",
            )
            require(
                type(spec.get("replicas")) is int and spec["replicas"] == 0
                and type(meta.get("generation")) is int and state.get("observedGeneration") == meta["generation"]
                and all(state.get(key, 0) == 0 for key in ("replicas", "readyReplicas", "availableReplicas", "terminatingReplicas")),
                "FUSE consumer controller is not quiesced",
            )
        return {identity: resource["metadata"]["resourceVersion"] for identity, resource in controls.items()}

    def verify_consumer_holds():
        require(consumer_holds() == holds, "FUSE consumer controller hold changed")

    def peer_census(ds, approved_pod):
        census = get("-n", "kube-system", "get", "pods", "-l", selector)["items"]
        validate_peer_readiness(ds, census, args.context)
        require(
            any(
                peer["metadata"]["uid"] == approved_pod["metadata"]["uid"]
                and peer["spec"]["nodeName"] == args.node
                for peer in census
            ),
            "approved pod missing from final census",
        )
        return {peer["spec"]["nodeName"]: peer for peer in census}

    def decision_pod(previous, expected_ds, phase, *, check_peers=False):
        before = read_same_pod(previous)
        if check_peers:
            observed_ds, _ = lab_node_authority(expected_ds, phase)
            peers = peer_census(observed_ds, before)
            validate_consumers_absent()
        if holds:
            verify_consumer_holds()
            lab_authority(expected_ds, phase)
            verify_consumer_holds()
        observed_ds, pins = lab_authority(expected_ds, phase)
        if check_peers:
            require(peer_census(observed_ds, before) == peers, "peer pods changed during drain validation")
        pod = read_same_pod(before)
        version = pod["metadata"].get("resourceVersion")
        require(
            nonempty_text(version) and pod == before,
            f"node pod changed during {phase}",
        )
        return pod, observed_ds, pins

    ds, pod, node_pins = live()
    validate_drain(
        receipt,
        candidate,
        args.context,
        args.node,
        pod["metadata"]["uid"],
        dt.datetime.now(dt.timezone.utc),
    )
    holds = consumer_holds() if lab else {}
    validate_consumers_absent()
    # Recheck both external authority and original evidence expiry after all consumer awaits.
    current_ds, current_pod, _ = live()
    require(
        current_ds["metadata"]["uid"] == ds["metadata"]["uid"]
        and current_ds["metadata"]["resourceVersion"]
        == ds["metadata"]["resourceVersion"],
        "daemonset changed during drain validation",
    )
    if lab:
        require_rollout_minor(get("version")["serverVersion"]["gitVersion"], ROLLOUT_TARGETS[args.context][1])
        pod, approved_ds, _ = decision_pod(current_pod, ds, "drain validation", check_peers=True)
        validate_original_pod(pod, receipt, revision_hash, lab=True)
        require(
            pod["metadata"]["labels"]["controller-revision-hash"]
            == current_pod["metadata"]["labels"]["controller-revision-hash"],
            "approved pod revision changed",
        )
        require(pod_ready(pod), "approved pod is no longer Ready")
        require(pod_owned_by(pod, approved_ds["metadata"]["uid"]), "unowned node pod")
    else:
        validate_consumers_absent()
        release = get(*CSI_HELM_RELEASE)
        version = require_rollout_helm_release(release, candidate, lab=False)
        require_legacy_resolved_chart(release, version, get)
        pod = read_same_pod(current_pod)
        validate_original_pod(pod, receipt, revision_hash, lab=False)
        require(pod_ready(pod) and pod_owned_by(pod, current_ds["metadata"]["uid"]), "approved pod is not Ready or is unowned")
    validate_drain(
        receipt,
        candidate,
        args.context,
        args.node,
        pod["metadata"]["uid"],
        dt.datetime.now(dt.timezone.utc),
    )
    options = {
        "apiVersion": "v1",
        "kind": "DeleteOptions",
        "preconditions": {"uid": receipt["nodePodUID"]},
        "gracePeriodSeconds": 30,
    }
    if lab:
        options["preconditions"]["resourceVersion"] = pod["metadata"]["resourceVersion"]
    action = {
        "node": args.node,
        "pod": pod["metadata"]["name"],
        "deleteOptions": options,
        "executed": args.execute,
    }
    if args.execute:
        subprocess.run(
            [
                "rtk",
                "proxy",
                "kc",
                args.context,
                "--request-timeout=15s",
                "delete",
                "--raw",
                "/api/v1/namespaces/kube-system/pods/" + pod["metadata"]["name"],
                "-f",
                "-",
            ],
            input=json.dumps(options),
            text=True,
            check=True,
            timeout=20,
        )
        deadline = time.monotonic() + 1800
        while True:
            pods = get("-n", "kube-system", "get", "pods", "-l", selector)["items"]
            if lab:
                verify_consumer_holds()
                _, node_pins = lab_node_authority(ds, "replacement")
            try:
                replacement = replacement_ready(
                    pods,
                    pod["metadata"]["uid"],
                    ds["metadata"]["uid"],
                    args.node,
                    revision_hash,
                    candidate,
                    node_pins,
                )
            except ValueError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "replacement not verified within 30m; stop and retain evidence"
                    )
                time.sleep(5)
                continue
            if lab:
                observed, approved_ds, node_pins = decision_pod(replacement, ds, "replacement")
                replacement = replacement_ready(
                    [observed],
                    receipt["nodePodUID"], approved_ds["metadata"]["uid"], args.node,
                    revision_hash, candidate, node_pins,
                )
            action["replacementUID"] = replacement["metadata"]["uid"]
            break
        action["nextGate"] = (
            "Verify mount ownership, CSI registration and disposable read/write; restore only named consumers, then obtain approval for the next node."
        )
    print(json.dumps(action, indent=2))


if __name__ == "__main__":
    main()
