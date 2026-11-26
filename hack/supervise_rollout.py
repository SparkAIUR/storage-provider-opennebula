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
import sys
import time
from pathlib import Path
from evidence_input import EvidenceError, canonical_json, require, strict_json_loads
from upgrade_evidence import (
    IMAGE_REFERENCE, ROLLOUT_TARGETS, SHA256_HEX, check_pod, containers_by_name, nonempty_text,
    pod_containers, resolved_aliases, rollout_node_images,
    validate_hplzdev_candidate,
    CSI_CONTROL_WORKLOADS, CSI_CONTROL_REPLICA_SETS, CSI_REVISIONS,
    CSI_HELM_RELEASE, HPLZDEV_CHART_VERSION, check_rollout_control_pods, control_workload_images,
    require_legacy_resolved_chart, require_rollout_helm_release, require_rollout_minor,
)


INVENTORY_FIO_JOBS = {
    "one-ds-validate-job-": "one-ds-validate-pvc-",
    "one-ds-bench-job-": "one-ds-bench-pvc-",
}
MANUAL_FIO_JOB = "one-ds-validate-job-"
INVENTORY_FIO_CLAIM = re.compile(r"one-ds-(bench|validate)-pvc-[a-z0-9][a-z0-9.-]{0,39}-[0-9a-f]{8}")


def inventory_claim_kind(name):
    match = INVENTORY_FIO_CLAIM.fullmatch(name or "")
    return match[1] if match else None


def evidence_digest(value):
    return hashlib.sha256(canonical_json(value).encode()).hexdigest()


def validate_inventory_fio_receipt(receipt, candidate, now):
    proof = receipt.get("rc4InventoryFio")
    digest = evidence_digest(candidate)
    require(
        receipt.get("cluster") == "hplzdev"
        and receipt.get("clusterUID") == candidate["clusterUIDs"]["hplzdev"]
        and receipt.get("candidateSHA256") == digest
        and isinstance(proof, dict)
        and all(proof.get(field) is True for field in (
            "startsPrevented", "retryHoldsFrozen", "mountsAndProcessesClear", "reclaimInputsFrozen",
        ))
        and isinstance(proof.get("evidenceSHA256"), str)
        and SHA256_HEX.fullmatch(proof["evidenceSHA256"]),
        "RC4 inventory fio quiescence evidence missing or unverified",
    )
    stamp = dt.datetime.fromisoformat(receipt["verifiedAt"])
    require(stamp.tzinfo and 0 <= (now - stamp).total_seconds() <= 300,
            "RC4 inventory fio quiescence evidence expired")


def inventory_fio_claims(pod_spec):
    return {
        claim for volume in pod_spec.get("volumes", [])
        if (claim := volume.get("persistentVolumeClaim", {}).get("claimName"))
    }


def inventory_fio_uses_bound_disk(claim, volume, namespace, claim_name):
    if not claim or not volume:
        return False
    cm, vm = claim["metadata"], volume["metadata"]
    uid = cm.get("uid")
    volume_name = claim["spec"].get("volumeName")
    spec = volume["spec"]
    ref, csi = spec.get("claimRef", {}), spec.get("csi", {})
    backend = csi.get("volumeAttributes", {}).get("storage-provider.opennebula.sparkaiur.io/backend")
    return (
        nonempty_text(uid) and nonempty_text(vm.get("uid"))
        and (cm.get("namespace"), cm.get("name")) == (namespace, claim_name)
        and vm.get("name") == volume_name == "pvc-" + uid
        and not (cm.get("deletionTimestamp") or vm.get("deletionTimestamp"))
        and claim.get("status", {}).get("phase") == volume.get("status", {}).get("phase") == "Bound"
        and (ref.get("namespace"), ref.get("name"), ref.get("uid")) == (namespace, claim_name, uid)
        and csi.get("driver") == "csi.opennebula.io" and csi.get("volumeHandle") == volume_name
        and backend in ("local", "ceph", "ceph-rbd")
        and vm.get("annotations", {}).get("storage-provider.opennebula.sparkaiur.io/backend", backend) == backend
    )


def require_inventory_fio_quiescent(jobs, pods, volumes, claims):
    def job_prefix(name):
        return next((prefix for prefix in INVENTORY_FIO_JOBS if name.startswith(prefix)), None)

    def benchmark_label(meta):
        return meta.get("labels", {}).get("app.kubernetes.io/component") == "datastore-benchmark"

    volumes_by_name = {v["metadata"]["name"]: v for v in volumes}
    claims_by_name = {(c["metadata"]["namespace"], c["metadata"]["name"]): c for c in claims}

    def uses_bound_disk(namespace, name):
        claim = claims_by_name.get((namespace, name), {})
        volume = volumes_by_name.get(claim.get("spec", {}).get("volumeName"))
        return inventory_fio_uses_bound_disk(claim, volume, namespace, name)

    known = {}
    for job in jobs:
        meta = job["metadata"]
        name = meta["name"]
        prefix = job_prefix(name)
        if not prefix and not benchmark_label(meta):
            continue
        namespace, uid = meta.get("namespace"), meta.get("uid")
        identity = (namespace, name)
        template = job["spec"]["template"]["spec"]
        claims = inventory_fio_claims(template)
        require(
            prefix and nonempty_text(namespace) and nonempty_text(uid) and identity not in known
            and job.get("apiVersion") == "batch/v1" and job.get("kind") == "Job"
            and claims == {INVENTORY_FIO_JOBS[prefix] + name[len(prefix):]}
            and any(c.get("name") == "fio" for c in template["containers"]),
            "cannot attribute a possible RC4 inventory fio Job",
        )
        status = job.get("status", {})
        conditions = {c.get("type") for c in status.get("conditions", []) if c.get("status") == "True"}
        terminal = conditions & {"Complete", "Failed"}
        job_quiescent = (
            not meta.get("deletionTimestamp")
            and all(type(status.get(field, 0)) is int and status.get(field, 0) == 0
                    for field in ("active", "ready", "terminating"))
            and (len(terminal) == 1
                 or (prefix != MANUAL_FIO_JOB and not terminal
                     and job["spec"].get("suspend") is True and "Suspended" in conditions))
        )
        disk = not job_quiescent and uses_bound_disk(namespace, next(iter(claims)))
        require(job_quiescent or disk, f"inventory fio Job {namespace}/{name} can still run or retry")
        known[identity] = (uid, claims, disk)

    for pod in pods:
        meta, spec = pod["metadata"], pod["spec"]
        namespace, name = meta.get("namespace"), meta["name"]
        owners = [owner for owner in meta.get("ownerReferences", []) if owner.get("controller") is True]
        claims = inventory_fio_claims(spec)
        possibly_inventory = (
            job_prefix(name) or benchmark_label(meta)
            or any(job_prefix(owner.get("name", "")) or (namespace, owner.get("name")) in known for owner in owners)
            or (any(c.get("name") == "fio" for c in spec.get("containers", []))
                and any(claim.startswith(tuple(INVENTORY_FIO_JOBS.values())) for claim in claims))
        )
        if not possibly_inventory:
            continue
        require(len(owners) == 1, "cannot attribute a possible RC4 inventory fio Pod")
        owner = owners[0]
        match = known.get((namespace, owner.get("name")))
        require(
            nonempty_text(meta.get("uid")) and match is not None
            and owner.get("apiVersion") == "batch/v1" and owner.get("kind") == "Job"
            and (owner.get("uid"), claims) == match[:2],
            "cannot attribute a possible RC4 inventory fio Pod",
        )
        if not meta.get("deletionTimestamp") and pod.get("status", {}).get("phase") in ("Succeeded", "Failed"):
            continue
        require(match[2] or uses_bound_disk(namespace, next(iter(claims))),
                f"inventory fio Pod {namespace}/{name} can still run")

    return {(namespace, claim) for (namespace, _), (_, claims, _) in known.items() for claim in claims}


def require_inventory_reclaim_resolved(volumes, claims, fio_claims):
    by_name = {(c["metadata"]["namespace"], c["metadata"]["name"]): c for c in claims}
    prefix = "storage-provider.opennebula.sparkaiur.io/"
    backend_key = prefix + "backend"
    driver = "csi.opennebula.io"
    bound = set()

    def validation_claim(key, meta):
        annotations = meta.get("annotations", {})
        labels = meta.get("labels", {})
        run = labels.get(prefix + "benchmark-run", "")
        name = key[1] or ""
        kind = inventory_claim_kind(name)
        return (
            key in fio_claims
            or prefix + "validation-request" in annotations or prefix + "validation-datastore-id" in annotations
            or (labels.get("app.kubernetes.io/component") == "datastore-benchmark"
                and run and kind == "bench"
                and name[:-8] == f"one-ds-bench-pvc-{run[:40].strip('-')}-")
            or kind == "validate"
        )

    for volume in volumes:
        meta, spec = volume["metadata"], volume["spec"]
        csi = spec.get("csi", {})
        ref = spec.get("claimRef", {})
        key = (ref.get("namespace"), ref.get("name"))
        claim = by_name.get(key, {})
        cm = claim.get("metadata", {})
        exact = (nonempty_text(ref.get("uid")) and cm.get("uid") == ref["uid"]
                 and claim.get("spec", {}).get("volumeName") == meta["name"])
        stable = (
            exact and nonempty_text(meta.get("uid"))
            and not (cm.get("deletionTimestamp") or meta.get("deletionTimestamp"))
            and claim.get("status", {}).get("phase") == volume.get("status", {}).get("phase") == "Bound"
        )
        cephfs = csi.get("driver") == driver and (
            csi.get("volumeHandle", "").startswith("cephfs:")
            or csi.get("volumeAttributes", {}).get(backend_key) == "cephfs"
            or meta.get("annotations", {}).get(backend_key) == "cephfs"
        )
        if exact:
            bound.add(key)
        kind = inventory_claim_kind(key[1])
        manual = kind == "validate" or (
            key in fio_claims and (key[1] or "").startswith(INVENTORY_FIO_JOBS[MANUAL_FIO_JOB])
        )
        require(not manual or inventory_fio_uses_bound_disk(claim, volume, *key),
                f"possible RC4 manual validation PV {meta['name']} has unresolved CephFS reclaim custody or may resume fio. "
                "Preserve the PV and claim and resolve custody under separate authority before activation")
        if not cephfs:
            continue
        plausible = (
            validation_claim(key, cm if exact else {})
            or (kind is not None and (not exact or cm.get("deletionTimestamp")))
        )
        require(not plausible or (stable and spec.get("persistentVolumeReclaimPolicy") == "Retain"),
                f"possible RC4 validation PV {meta['name']} has unresolved CephFS reclaim custody. "
                "Preserve the PV and backing and resolve custody under separate authority before activation")

    for key, claim in by_name.items():
        spec = claim["spec"]
        if key in bound or not validation_claim(key, claim["metadata"]):
            continue
        if spec.get("volumeMode") == "Block" and not spec.get("volumeName"):
            continue
        require(False, f"possible RC4 validation PVC {key[0]}/{key[1]} can provision unresolved CephFS reclaim. "
                "Resolve custody under separate authority before activation")


def require_legacy_inventory_stopped(workload, pods):
    meta, spec, status = workload["metadata"], workload["spec"], workload.get("status", {})
    require(
        workload.get("kind") == "Deployment" and workload.get("apiVersion") == "apps/v1"
        and meta.get("namespace") == "kube-system" and meta.get("name") == "opennebula-csi-inventory"
        and nonempty_text(meta.get("uid")) and nonempty_text(meta.get("resourceVersion"))
        and not meta.get("deletionTimestamp") and type(meta.get("generation")) is int and status.get("observedGeneration") == meta["generation"]
        and type(spec.get("replicas")) is int and spec["replicas"] == 0
        and all(type(status.get(key, 0)) is int and status.get(key, 0) == 0
                for key in ("replicas", "readyReplicas", "availableReplicas", "terminatingReplicas")),
        "RC4 inventory controller is not stopped",
    )
    require(
        not any(
            (pod["metadata"].get("namespace") == meta["namespace"]
             and (pod["metadata"].get("labels", {}).get("app.kubernetes.io/component") == "inventory-controller"
                  or any(c.get("name") == "inventory-controller" for c in pod["spec"].get("containers", []))))
            and (pod.get("status", {}).get("phase") not in ("Succeeded", "Failed")
                 or pod["metadata"].get("deletionTimestamp"))
            for pod in pods
        ),
        "an RC4 inventory controller Pod can still start fio",
    )
    return meta["uid"], meta["generation"], meta["resourceVersion"]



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
    require(receipt["candidateSHA256"] == evidence_digest(candidate), "candidate changed since approval")
    require(
        receipt["operatorApproval"] == f"replace {context}/{node}/{uid}",
        "explicit one-node approval missing",
    )
    return validate_drain_evidence(receipt, candidate, now, lab=lab)


def validate_drain_evidence(receipt, candidate, now, *, lab):
    stamp = dt.datetime.fromisoformat(receipt["verifiedAt"])
    require(
        stamp.tzinfo and 0 <= (now - stamp).total_seconds() <= 300,
        "mount/process evidence expired",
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
        validate_inventory_fio_receipt(receipt, candidate, now)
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


def hplzdev_delete_options(uid, version):
    return {"apiVersion": "v1", "kind": "DeleteOptions",
            "preconditions": {"uid": uid, "resourceVersion": version}, "gracePeriodSeconds": 30}


def validate_replacement_receipt(proof, action, original, candidate, node, now):
    uid = original["nodePodUID"]
    identity = {
        "cluster": "hplzdev", "clusterUID": candidate["clusterUIDs"]["hplzdev"],
        "candidateSHA256": evidence_digest(candidate), "node": node,
        "nodeUID": original["nodeUID"], "nodePodUID": uid,
        "revision": candidate["nodeRevisions"]["hplzdev"],
    }
    options = action.get("deleteOptions", {})
    version = options.get("preconditions", {}).get("resourceVersion")
    require(
        action.get("kind") == "OpenNebulaFuseDeletion/v1"
        and all(action.get(key) == value for key, value in identity.items())
        and action.get("drainSHA256") == evidence_digest(original)
        and nonempty_text(action.get("daemonSetUID"))
        and isinstance(action.get("authoritySHA256"), str) and SHA256_HEX.fullmatch(action["authoritySHA256"])
        and isinstance(action.get("holdsSHA256"), str) and SHA256_HEX.fullmatch(action["holdsSHA256"])
        and nonempty_text(action.get("pod"))
        and nonempty_text(version) and options == hplzdev_delete_options(uid, version),
        "acknowledged deletion identity differs",
    )
    authorized, acknowledged, verified = (
        dt.datetime.fromisoformat(value) for value in (
            action["authorizedAt"], action["acknowledgedAt"], proof["verifiedAt"],
        )
    )
    require(
        all(stamp.tzinfo for stamp in (authorized, acknowledged, verified))
        and authorized <= acknowledged <= verified,
        "replacement evidence must follow the acknowledged deletion",
    )
    validate_drain(original, candidate, "hplzdev", node, uid, authorized)
    require(
        proof.get("kind") == "OpenNebulaFuseReplacement/v1"
        and all(proof.get(key) == value for key, value in identity.items())
        and proof.get("deletionSHA256") == evidence_digest(action)
        and nonempty_text(proof.get("replacementPodUID")) and proof["replacementPodUID"] != uid
        and proof.get("consumerPods") == original["consumerPods"],
        "replacement receipt identity differs from acknowledged deletion",
    )
    validate_drain_evidence(proof, candidate, now, lab=True)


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
    p.add_argument("--node")
    p.add_argument("--check-inventory-fio", action="store_true")
    p.add_argument("--candidate", type=Path, required=True)
    p.add_argument("--drain", type=Path, required=True)
    p.add_argument("--verify-replacement", type=Path, metavar="DELETION_RECORD")
    p.add_argument("--replacement-drain", type=Path)
    p.add_argument("--execute", action="store_true")
    args = p.parse_args()
    resume = args.verify_replacement is not None
    require(resume == (args.replacement_drain is not None),
            "replacement verification requires both the deletion record and replacement receipt")
    if resume:
        require(args.context == "hplzdev" and not (args.execute or args.check_inventory_fio),
                "replacement continuation is read-only and hplzdev-only")
    if args.check_inventory_fio:
        require(args.context == "hplzdev" and not args.execute, "inventory fio check is read-only and hplzdev-only")
    else:
        require(nonempty_text(args.node), "--node is required for node supervision")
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
    if resume:
        deletion = strict_json_loads(args.verify_replacement.read_bytes())
        proof = strict_json_loads(args.replacement_drain.read_bytes())
        validate_replacement_receipt(proof, deletion, receipt, candidate, args.node, dt.datetime.now(dt.timezone.utc))
    else:
        proof = receipt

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
    def complete_census(resource):
        response = get("get", resource, "-A")
        require(isinstance(response.get("items"), list) and not response.get("metadata", {}).get("continue"),
                f"incomplete inventory fio {resource} census")
        return response["items"]

    def inventory_fio_quiescent(*, before_activation=False):
        validate_inventory_fio_receipt(proof, candidate, dt.datetime.now(dt.timezone.utc))
        if before_activation:
            release = get(*CSI_HELM_RELEASE)
            require_rollout_helm_release(release, {"chartVersion": "0.6.0-rc.4"}, lab=False)
            require_legacy_resolved_chart(release, "0.6.0-rc.4", get)
            workload = get(*CSI_CONTROL_WORKLOADS["inventory"])
            hold = require_legacy_inventory_stopped(workload, complete_census("pods"))
        jobs, pods = complete_census("jobs"), complete_census("pods")
        volumes, claims = complete_census("pv"), complete_census("pvc")
        fio_claims = require_inventory_fio_quiescent(jobs, pods, volumes, claims)
        require_inventory_reclaim_resolved(volumes, claims, fio_claims)
        if before_activation:
            workload = get(*CSI_CONTROL_WORKLOADS["inventory"])
            require(require_legacy_inventory_stopped(workload, complete_census("pods")) == hold,
                    "RC4 inventory controller hold changed during census")
        validate_inventory_fio_receipt(proof, candidate, dt.datetime.now(dt.timezone.utc))

    if args.check_inventory_fio:
        inventory_fio_quiescent(before_activation=True)
        print(json.dumps({"rc4InventoryFioQuiescent": True, "executed": False}))
        return

    selector = (
        "app.kubernetes.io/component=node,app.kubernetes.io/instance=opennebula-csi"
    )

    decision_selector = "app.kubernetes.io/instance=opennebula-csi,app.kubernetes.io/component in (node,controller,inventory-controller)"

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
        workloads = {key: get(*query) for key, query in CSI_CONTROL_WORKLOADS.items()}
        for key, workload in workloads.items():
            control_workload_images(workload, key, candidate["images"])
        release = get(*CSI_HELM_RELEASE)
        require_rollout_helm_release(release, candidate, lab=True)
        observed_ds, pins = lab_node_authority(expected_ds, phase)
        inputs = [*workloads.values(), release, observed_ds]
        authority = []
        for resource in inputs:
            metadata = resource["metadata"]
            uid, generation = metadata.get("uid"), metadata.get("generation")
            require(nonempty_text(uid) and type(generation) is int and not metadata.get("deletionTimestamp"),
                    f"rollout input identity is unverified during {phase}")
            authority.append((uid, generation, resource["spec"]))
        if frozen_authority is None:
            if resume:
                require(evidence_digest(authority) == deletion["authoritySHA256"],
                        "rollout inputs differ from the acknowledged deletion")
            frozen_authority = authority
        require(authority == frozen_authority, f"rollout inputs changed during {phase}")
        return observed_ds, pins, workloads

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

    def peer_census(ds, approved_pod, census):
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
            peers = peer_census(observed_ds, before, get("-n", "kube-system", "get", "pods", "-l", selector)["items"])
            validate_consumers_absent()
        inventory_fio_quiescent()
        if holds:
            verify_consumer_holds()
            lab_authority(expected_ds, phase)
            verify_consumer_holds()
        revisions, replica_sets = get(*CSI_REVISIONS), get(*CSI_CONTROL_REPLICA_SETS)
        observed_ds, pins, workloads = lab_authority(expected_ds, phase)
        pod = read_same_pod(before)
        version = pod["metadata"].get("resourceVersion")
        require(
            nonempty_text(version) and pod == before,
            f"node pod changed during {phase}",
        )
        census = get("-n", "kube-system", "get", "pods", "-l", decision_selector)
        require(isinstance(census.get("items"), list) and not census.get("metadata", {}).get("continue"),
                "incomplete final CSI pod census")
        nodes, controls = [], []
        for item in census["items"]:
            component = item["metadata"].get("labels", {}).get("app.kubernetes.io/component")
            if component == "node":
                nodes.append(item)
            else:
                controls.append(item)
        check_rollout_control_pods(workloads, revisions, replica_sets, {"items": controls}, candidate)
        current = [item for item in nodes if item["spec"].get("nodeName") == args.node]
        require(len(current) == 1 and all(current[0][key] == pod[key] for key in ("metadata", "spec", "status")),
                f"node pod changed during {phase}")
        if check_peers:
            require(pod_ready(current[0]), "approved pod is no longer Ready")
            require(peer_census(observed_ds, pod, nodes) == peers, "peer pods changed during drain validation")
        else:
            require(all(item["metadata"]["uid"] != receipt["nodePodUID"] for item in nodes),
                    "old node pod remains")
        return current[0], observed_ds, pins

    def confirm_replacement(replacement, ds):
        observed, approved_ds, pins = decision_pod(replacement, ds, "replacement")
        verified = replacement_ready(
            [observed], receipt["nodePodUID"], approved_ds["metadata"]["uid"], args.node,
            revision_hash, candidate, pins,
        )
        if resume:
            require(verified["metadata"]["uid"] == proof["replacementPodUID"],
                    "replacement Pod UID differs from the receipt")
        validate_drain_evidence(proof, candidate, dt.datetime.now(dt.timezone.utc), lab=True)
        return verified

    next_gate = (
        "Verify mount ownership, CSI registration and disposable read/write; restore only named consumers, then obtain approval for the next node."
    )
    if resume:
        require_rollout_minor(get("version")["serverVersion"]["gitVersion"], ROLLOUT_TARGETS[args.context][1])
        ds, pins = daemonset_evidence()
        require(ds["metadata"]["uid"] == deletion["daemonSetUID"],
                "daemonset differs from the acknowledged deletion")
        holds = consumer_holds()
        require(evidence_digest(list(holds.items())) == deletion["holdsSHA256"],
                "FUSE consumer holds differ from the acknowledged deletion")
        validate_consumers_absent()
        pods = get("-n", "kube-system", "get", "pods", "-l", selector)["items"]
        ready = replacement_ready(pods, receipt["nodePodUID"], ds["metadata"]["uid"], args.node,
                                  revision_hash, candidate, pins)
        replacement = confirm_replacement(ready, ds)
        print(json.dumps({"node": args.node, "replacementUID": replacement["metadata"]["uid"],
                          "executed": False, "nextGate": next_gate}, indent=2))
        return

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
        pod, _, _ = decision_pod(current_pod, ds, "drain validation", check_peers=True)
        validate_original_pod(pod, receipt, revision_hash, lab=True)
        require(
            pod["metadata"]["labels"]["controller-revision-hash"]
            == current_pod["metadata"]["labels"]["controller-revision-hash"],
            "approved pod revision changed",
        )
    else:
        validate_consumers_absent()
        release = get(*CSI_HELM_RELEASE)
        version = require_rollout_helm_release(release, candidate, lab=False)
        require_legacy_resolved_chart(release, version, get)
        pod = read_same_pod(current_pod)
        validate_original_pod(pod, receipt, revision_hash, lab=False)
        require(pod_ready(pod) and pod_owned_by(pod, current_ds["metadata"]["uid"]), "approved pod is not Ready or is unowned")
    authorized_at = dt.datetime.now(dt.timezone.utc)
    validate_drain(
        receipt,
        candidate,
        args.context,
        args.node,
        pod["metadata"]["uid"],
        authorized_at,
    )
    options = {
        "apiVersion": "v1",
        "kind": "DeleteOptions",
        "preconditions": {"uid": receipt["nodePodUID"]},
        "gracePeriodSeconds": 30,
    }
    if lab:
        options = hplzdev_delete_options(receipt["nodePodUID"], pod["metadata"]["resourceVersion"])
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
        if lab:
            deletion = {
                "kind": "OpenNebulaFuseDeletion/v1", "cluster": args.context,
                "clusterUID": receipt["clusterUID"], "candidateSHA256": receipt["candidateSHA256"],
                "node": args.node, "nodeUID": receipt["nodeUID"], "nodePodUID": receipt["nodePodUID"],
                "pod": action["pod"], "deleteOptions": options, "revision": revision_hash,
                "daemonSetUID": ds["metadata"]["uid"], "drainSHA256": evidence_digest(receipt),
                "authoritySHA256": evidence_digest(frozen_authority), "holdsSHA256": evidence_digest(list(holds.items())),
                "authorizedAt": authorized_at.isoformat(),
                "acknowledgedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
            }
            print(canonical_json(deletion), file=sys.stderr, flush=True)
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
                replacement = confirm_replacement(replacement, ds)
            action["replacementUID"] = replacement["metadata"]["uid"]
            break
        action["nextGate"] = next_gate
    print(json.dumps(action, indent=2))


if __name__ == "__main__":
    main()
