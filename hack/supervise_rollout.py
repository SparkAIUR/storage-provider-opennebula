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
    IMAGE_REFERENCE, TARGETS, SHA256_HEX, check_pod, containers_by_name, nonempty_text, ready,
    pod_containers, resolved_aliases, rollout_node_images,
    validate_rc1_candidate, rc1_binding_authority, rc1_node_account, require_rc1_node_pod,
    CSI_CONTROL_WORKLOADS, CSI_CONTROL_REPLICA_SETS, CSI_REVISIONS, CSI_ROLLOUT_PODS,
    CSI_HELM_RELEASE, check_rollout_control_pods, control_workload_images,
    rc1_rollout_pods, require_rc1_single_controller,
    read_rc1_chart_source, require_rc1_chart_source, require_rc1_desired_release,
    require_rc1_node_placement, require_rc1_storage_classes,
    RC1_ROLLOUT_CONTEXT, node_ready, rc1_node_names, read_rc1_node_census, require_rc1_ready_nodes,
    require_legacy_resolved_chart, require_not_terminating, require_rc1_rollout_scope, require_rollout_helm_release, require_rollout_minor,
)


INVENTORY_FIO_JOBS = {
    "one-ds-validate-job-": "one-ds-validate-pvc-",
    "one-ds-bench-job-": "one-ds-bench-pvc-",
}
MANUAL_FIO_JOB = "one-ds-validate-job-"
INVENTORY_FIO_CLAIM = re.compile(r"one-ds-(bench|validate)-pvc-[a-z0-9][a-z0-9.-]{0,39}-[0-9a-f]{8}")
BENCHMARK_RUNS = "opennebuladatastorebenchmarkruns.storageprovider.opennebula.sparkaiur.io"


def inventory_claim_kind(name):
    match = INVENTORY_FIO_CLAIM.fullmatch(name or "")
    return match[1] if match else None


def evidence_digest(value):
    return hashlib.sha256(canonical_json(value).encode()).hexdigest()


class ExpiredDrainEvidence(EvidenceError):
    pass


def require_fresh_drain(receipt, now, message):
    stamp = dt.datetime.fromisoformat(receipt["verifiedAt"])
    if not stamp.tzinfo or not 0 <= (now - stamp).total_seconds() <= 300:
        raise ExpiredDrainEvidence(message)


def validate_inventory_fio_receipt(receipt, candidate, now, context=RC1_ROLLOUT_CONTEXT):
    proof = receipt.get("rc3InventoryFio" if context == RC1_ROLLOUT_CONTEXT else "inventoryFio")
    digest = evidence_digest(candidate)
    require(
        receipt.get("cluster") == context
        and receipt.get("clusterUID") == candidate["clusterUIDs"][context]
        and receipt.get("candidateSHA256") == digest
        and isinstance(proof, dict)
        and all(proof.get(field) is True for field in (
            "startsPrevented", "retryHoldsFrozen", "mountsAndProcessesClear", "reclaimInputsFrozen",
        ))
        and isinstance(proof.get("evidenceSHA256"), str)
        and SHA256_HEX.fullmatch(proof["evidenceSHA256"]),
        "RC3 inventory fio quiescence evidence missing or unverified",
    )
    require_fresh_drain(receipt, now, "RC3 inventory fio quiescence evidence expired")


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


def require_no_pending_auto_benchmark_runs(runs):
    for run in runs:
        metadata = run.get("metadata") if isinstance(run, dict) else None
        require(isinstance(metadata, dict) and nonempty_text(metadata.get("name")),
                "inventory benchmark Run identity is unverified")
        if metadata["name"].lower() != "auto" or nonempty_text(metadata.get("deletionTimestamp")):
            continue
        status = run.get("status")
        generation = metadata.get("generation")
        require(isinstance(status, dict) and type(generation) is int and generation > 0
                and type(status.get("observedGeneration")) is int and status["observedGeneration"] == generation
                and status.get("phase") in ("Succeeded", "Failed"),
                "unresolved auto benchmark Run blocks hpldb rollout")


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
            "cannot attribute a possible RC3 inventory fio Job",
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
        require(len(owners) == 1, "cannot attribute a possible RC3 inventory fio Pod")
        owner = owners[0]
        match = known.get((namespace, owner.get("name")))
        require(
            nonempty_text(meta.get("uid")) and match is not None
            and owner.get("apiVersion") == "batch/v1" and owner.get("kind") == "Job"
            and (owner.get("uid"), claims) == match[:2],
            "cannot attribute a possible RC3 inventory fio Pod",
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
                f"possible RC3 manual validation PV {meta['name']} has unresolved CephFS reclaim custody or may resume fio. "
                "Preserve the PV and claim and resolve custody under separate authority before activation")
        plausible = (
            validation_claim(key, cm if exact else {})
            or (kind is not None and (not exact or cm.get("deletionTimestamp")))
        )
        require(not plausible or inventory_fio_uses_bound_disk(claim, volume, *key)
                or (cephfs and stable and spec.get("persistentVolumeReclaimPolicy") == "Retain"),
                f"possible RC3 validation PV {meta['name']} has unresolved CephFS reclaim custody. "
                "Preserve the PV and backing and resolve custody under separate authority before activation")

    for key, claim in by_name.items():
        spec = claim["spec"]
        if key in bound or not validation_claim(key, claim["metadata"]):
            continue
        if spec.get("volumeMode") == "Block" and not spec.get("volumeName"):
            continue
        require(False, f"possible RC3 validation PVC {key[0]}/{key[1]} can provision unresolved CephFS reclaim. "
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
        "RC3 inventory controller is not stopped",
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
        "an RC3 inventory controller Pod can still start fio",
    )
    return meta["uid"], meta["generation"], meta["resourceVersion"]



def validate_drain(receipt, candidate, context, node, uid, now):
    rc1 = require_rc1_rollout_scope(candidate, context)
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
    require_fresh_drain(receipt, now, "mount/process evidence expired")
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
        if rc1:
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
        isinstance(receipt["consumerPods"], list) if rc1 else receipt["consumerPods"] is not None,
        "named FUSE consumer inventory missing",
    )
    if rc1:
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


def validate_approved_node(node, receipt, *, rc1):
    require(
        (not rc1 or nonempty_text(node["metadata"]["uid"]))
        and node["metadata"]["uid"] == receipt["nodeUID"]
        and node["metadata"]["name"] == receipt["node"],
        "node UID differs",
    )
    if rc1:
        require(not node["metadata"].get("deletionTimestamp"), "approved node is terminating")
    require(
        node["spec"].get("unschedulable") is True, "node must be cordoned before drain"
    )
    require(node_ready(node), "node not Ready")


def pod_owned_by(pod, uid):
    return any(
        o.get("uid") == uid and o.get("controller") is True
        for o in pod["metadata"].get("ownerReferences", [])
    )


def validate_original_pod(pod, receipt, revision, *, rc1):
    require(
        (not rc1 or nonempty_text(pod["metadata"]["uid"]))
        and pod["metadata"]["uid"] == receipt["nodePodUID"]
        and pod["spec"]["nodeName"] == receipt["node"],
        "node pod changed",
    )
    old_revision = pod["metadata"]["labels"].get("controller-revision-hash")
    if rc1:
        require(nonempty_text(old_revision), "old node revision missing")
    require(old_revision != revision, "node already upgraded")


def daemonset_peer_counts_ready(ds, context, *, rc1=False):
    count = TARGETS[context][0]
    return (
        all(ds["status"].get(k) == count for k in ("desiredNumberScheduled", "numberReady", "numberAvailable"))
        and (not rc1 or ds["status"].get("numberMisscheduled", 0) == ds["status"].get("numberUnavailable", 0) == 0)
    )


def validate_peer_readiness(ds, pods, context, *, check_counts=True, rc1=False):
    require_not_terminating(ds, "node DaemonSet")
    count = TARGETS[context][0]
    if check_counts:
        require(daemonset_peer_counts_ready(ds, context, rc1=rc1), "another node unavailable")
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
    rc1 = require_rc1_rollout_scope(candidate, context)
    validate_approved_node(node, receipt, rc1=rc1)
    require(
        ds["spec"]["updateStrategy"]["type"] == "OnDelete", "wrong live update strategy"
    )
    require(
        ds["status"].get("observedGeneration") == ds["metadata"]["generation"],
        "stale daemonset",
    )
    validate_peer_readiness(ds, pods, context, rc1=rc1)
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
    validate_original_pod(pod, receipt, candidate["nodeRevisions"][context], rc1=rc1)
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
    p.add_argument("--context", choices=TARGETS, required=True)
    p.add_argument("--node")
    p.add_argument("--check-inventory-fio", action="store_true")
    p.add_argument("--check-target-profile", action="store_true")
    p.add_argument("--preactivation-evidence", type=Path)
    p.add_argument("--planned-release", type=Path)
    p.add_argument("--candidate", type=Path, required=True)
    p.add_argument("--drain", type=Path, required=True)
    p.add_argument("--execute", action="store_true")
    args = p.parse_args()
    if args.check_inventory_fio:
        require(args.context == RC1_ROLLOUT_CONTEXT and not args.execute, "inventory fio check is read-only and hpldb-only")
    elif args.check_target_profile:
        require(args.context in ("hplsvc", "bravo") and not args.execute, "target profile check is read-only")
    else:
        require(nonempty_text(args.node), "--node is required for node supervision")
    candidate = strict_json_loads(args.candidate.read_bytes())
    rc1 = require_rc1_rollout_scope(candidate, args.context)
    require(not args.check_inventory_fio or rc1, "inventory fio check requires the exact RC1 candidate")
    if rc1:
        validate_rc1_candidate(candidate, args.context)
    if args.check_inventory_fio or args.check_target_profile:
        require(args.planned_release is not None, "preactivation check requires --planned-release")
        require(rc1, "preactivation check requires exact RC1")
        planned = strict_json_loads(args.planned_release.read_bytes())
        require_rc1_desired_release(planned, candidate, args.context)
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
        (not rc1 or nonempty_text(ns["metadata"]["uid"]))
        and ns["metadata"]["uid"] == candidate["clusterUIDs"][args.context],
        "wrong live cluster",
    )
    profile = None
    if rc1 and args.context != RC1_ROLLOUT_CONTEXT:
        profile = candidate["rolloutProfiles"][args.context]
        require(args.preactivation_evidence is not None, "reviewed preactivation evidence is required")
        data = args.preactivation_evidence.read_bytes()
        proof = strict_json_loads(data)
        require(hashlib.sha256(data).hexdigest() == profile["preactivationSHA256"]
                and proof.get("clusterUID") == profile["clusterUID"]
                and proof.get("cluster") == args.context
                and proof.get("helmSpecSHA256") == profile["helmSpecSHA256"]
                and proof.get("sourceCommit") == candidate["sourceCommit"]
                and all(proof.get(key) is True for key in (
                    "controlPlaneHealthy", "legacyStorageCustodyVerified", "previousWindowPassed"
                )), "reviewed preactivation evidence differs from the target profile")

    def complete_census(resource):
        response = get("get", resource, "-A")
        require(isinstance(response.get("items"), list) and not response.get("metadata", {}).get("continue"),
                f"incomplete inventory fio {resource} census")
        return response["items"]

    def rc3_deployment():
        release = get(*CSI_HELM_RELEASE)
        deployment = require_rollout_helm_release(release, {"chartVersion": "0.6.0-rc.3"}, rc1=False)
        uid = release["metadata"].get("uid")
        require(nonempty_text(uid), "RC3 HelmRelease UID is unverified")
        require_legacy_resolved_chart(release, deployment[0], get)
        return uid, release["metadata"]["generation"], release["spec"], deployment

    def inventory_fio_quiescent(*, before_activation=False):
        validate_inventory_fio_receipt(receipt, candidate, dt.datetime.now(dt.timezone.utc), args.context)
        if before_activation:
            deployment = rc3_deployment()
            workload = get(*CSI_CONTROL_WORKLOADS["inventory"])
            hold = require_legacy_inventory_stopped(workload, complete_census("pods"))
        require_no_pending_auto_benchmark_runs(complete_census(BENCHMARK_RUNS))
        jobs, pods = complete_census("jobs"), complete_census("pods")
        volumes, claims = complete_census("pv"), complete_census("pvc")
        fio_claims = require_inventory_fio_quiescent(jobs, pods, volumes, claims)
        require_inventory_reclaim_resolved(volumes, claims, fio_claims)
        if before_activation:
            workload = get(*CSI_CONTROL_WORKLOADS["inventory"])
            require(require_legacy_inventory_stopped(workload, complete_census("pods")) == hold,
                    "RC3 inventory controller hold changed during census")
            require(rc3_deployment() == deployment, "RC3 Helm deployment changed during census")
        validate_inventory_fio_receipt(receipt, candidate, dt.datetime.now(dt.timezone.utc), args.context)

    selector = (
        "app.kubernetes.io/component=node,app.kubernetes.io/instance=opennebula-csi"
    )

    if args.check_inventory_fio:
        require_rollout_minor(get("version")["serverVersion"]["gitVersion"], TARGETS[args.context][1])
        source_authority = require_rc1_chart_source(read_rc1_chart_source(get), candidate)
        planned_values = planned["spec"]["values"]

        def read_ready_rc3_cohort():
            ds = get("-n", "kube-system", "get", "ds", "opennebula-csi-node")
            require(ds["spec"]["updateStrategy"]["type"] == "OnDelete", "wrong live update strategy")
            require_rc1_node_placement(planned_values, ds)
            uid, generation = ds["metadata"].get("uid"), ds["metadata"].get("generation")
            require(nonempty_text(uid) and type(generation) is int
                    and ds["status"].get("observedGeneration") == generation,
                    "stale daemonset")
            pods = get("-n", "kube-system", "get", "pods", "-l", selector)
            require(not pods.get("metadata", {}).get("continue"), "incomplete CSI pod census")
            validate_peer_readiness(ds, pods["items"], args.context, rc1=True)
            names = rc1_node_names({"nodePods": pods})
            nodes = require_rc1_ready_nodes(read_rc1_node_census(kc), names)
            pod_uids = {pod["spec"]["nodeName"]: pod["metadata"].get("uid") for pod in pods["items"]}
            require(all(nonempty_text(uid) for uid in pod_uids.values()) and len(set(pod_uids.values())) == len(names),
                    "CSI pod identity is unverified")
            node_uids = {name: node["metadata"]["uid"] for name, node in nodes.items()}
            controller = get(*CSI_CONTROL_WORKLOADS["controller"])
            _, controls = rc1_rollout_pods(get(*CSI_ROLLOUT_PODS), controller)
            controller_identity = require_rc1_single_controller(controller, controls)
            require_rc1_storage_classes(planned_values, get("get", "storageclasses.storage.k8s.io"))
            return (uid, generation, node_uids, pod_uids), controller_identity

        cohort, controller_identity = read_ready_rc3_cohort()
        inventory_fio_quiescent(before_activation=True)
        current_cohort, current_controller = read_ready_rc3_cohort()
        require(current_cohort == cohort, "RC3 node cohort changed during census")
        require(current_controller == controller_identity, "RC3 CSI controller changed during census")
        require(require_rc1_chart_source(read_rc1_chart_source(get), candidate) == source_authority,
                "hpldb staged chart source changed during census")
        validate_inventory_fio_receipt(receipt, candidate, dt.datetime.now(dt.timezone.utc), args.context)
        print(json.dumps({"rc3InventoryFioQuiescent": True, "executed": False}))
        return

    if args.check_target_profile:
        def check_target():
            release = get(*CSI_HELM_RELEASE)
            deployment = require_rollout_helm_release(
                release, {"chartVersion": profile["previousChartVersion"]}, rc1=False,
            )
            require(ready(release), "current HelmRelease is not Ready")
            require_legacy_resolved_chart(release, deployment[0], get)
            require_rollout_minor(get("version")["serverVersion"]["gitVersion"], TARGETS[args.context][1])
            ds = get("-n", "kube-system", "get", "ds", "opennebula-csi-node")
            require_rc1_node_placement(planned["spec"]["values"], ds)
            pods = get("-n", "kube-system", "get", "pods", "-l", selector)
            validate_peer_readiness(ds, pods["items"], args.context, rc1=True)
            names = rc1_node_names({"nodePods": pods}, args.context)
            require(set(names) == set(profile["nodes"]), "node cohort differs from approved target")
            nodes = require_rc1_ready_nodes(read_rc1_node_census(kc), names, context=args.context)
            require_rc1_storage_classes(planned["spec"]["values"], complete_census("storageclasses"), args.context)
            source = require_rc1_chart_source(read_rc1_chart_source(get), candidate)
            return (deployment, ds["metadata"]["uid"], ds["metadata"]["generation"], source,
                    {name: node["metadata"]["uid"] for name, node in nodes.items()})

        observed = check_target()
        workload = get(*CSI_CONTROL_WORKLOADS["inventory"])
        hold = require_legacy_inventory_stopped(workload, complete_census("pods"))
        inventory_fio_quiescent()
        require(require_legacy_inventory_stopped(get(*CSI_CONTROL_WORKLOADS["inventory"]), complete_census("pods")) == hold
                and check_target() == observed, "target authority changed during preactivation census")
        print(json.dumps({"approvedTargetReady": True, "executed": False}))
        return

    revision_hash = candidate["nodeRevisions"][args.context]

    def daemonset_evidence():
        ds = get("-n", "kube-system", "get", "ds", "opennebula-csi-node")
        pins = None
        if rc1:
            require(ds["spec"]["updateStrategy"]["type"] == "OnDelete", "wrong live update strategy")
            require(nonempty_text(revision_hash), "candidate revision missing")
            revision = get(
                "-n", "kube-system", "get", "controllerrevision",
                ds["metadata"]["name"] + "-" + revision_hash,
            )
            pins = rollout_node_images(ds, revision, revision_hash, candidate["images"])
            rc1_node_account(ds["spec"]["template"]["spec"])
        return ds, pins

    def read_node_census(names):
        require(args.node in names, "eligible pod coverage differs")
        nodes = require_rc1_ready_nodes(read_rc1_node_census(kc), names, selected=args.node, require_topology=True, context=args.context)
        return nodes[args.node], {name: node["metadata"].get("uid") for name, node in nodes.items()}

    def recheck_node_census():
        node, identities = read_node_census(admitted_nodes.keys())
        if profile is not None:
            require(set(nodes) == set(profile["nodes"]), "live node cohort differs from approved target")
        validate_approved_node(node, receipt, rc1=True)
        require(identities == admitted_nodes, "peer Node identities changed during supervision")

    def live_pod(ds):
        pods = get("-n", "kube-system", "get", "pods", "-l", selector)["items"]
        if rc1:
            node, identities = read_node_census({pod["spec"]["nodeName"] for pod in pods})
        else:
            node, identities = get("get", "node", args.node), None
        pod = validate_live(ds, pods, node, receipt, candidate, args.context)
        return pod, identities

    def lab_daemonset_authority(expected_ds, phase):
        observed, pins = daemonset_evidence()
        require(
            observed["metadata"]["uid"] == expected_ds["metadata"]["uid"]
            and observed["spec"] == expected_ds["spec"]
            and observed["status"].get("observedGeneration") == observed["metadata"]["generation"],
            f"daemonset changed during {phase}",
        )
        return observed, pins

    def read_lab_authority(expected_ds, phase):
        workloads = {key: get(*query) for key, query in CSI_CONTROL_WORKLOADS.items()}
        for key, workload in workloads.items():
            control_workload_images(workload, key, candidate["images"], rc1=True)
        release = get(*CSI_HELM_RELEASE)
        deployment = require_rollout_helm_release(release, candidate, rc1=True, context=args.context)
        source_authority = require_rc1_chart_source(read_rc1_chart_source(get), candidate)
        observed_ds, pins = lab_daemonset_authority(expected_ds, phase)
        inputs = [*workloads.values(), release, observed_ds]
        authority = []
        for resource in inputs:
            metadata = resource["metadata"]
            uid, generation = metadata.get("uid"), metadata.get("generation")
            require(nonempty_text(uid) and type(generation) is int and not metadata.get("deletionTimestamp"),
                    f"rollout input identity is unverified during {phase}")
            authority.append((uid, generation, resource["spec"]))
        authority.append(deployment)
        authority.extend(source_authority)
        return authority, observed_ds, pins, workloads

    def lab_authority(expected_ds, phase):
        authority, observed_ds, pins, workloads = read_lab_authority(expected_ds, phase)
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

    def peer_census(ds, approved_pod, census, *, check_counts=True):
        validate_peer_readiness(ds, census, args.context, check_counts=check_counts, rc1=True)
        require(
            any(
                peer["metadata"]["uid"] == approved_pod["metadata"]["uid"]
                and peer["spec"]["nodeName"] == args.node
                for peer in census
            ),
            "approved pod missing from final census",
        )
        identities = {peer["spec"]["nodeName"]: peer["metadata"].get("uid") for peer in census}
        require(all(nonempty_text(uid) for uid in identities.values()) and len(set(identities.values())) == len(identities),
                "peer pod identity is unverified")
        require(identities.keys() == admitted_nodes.keys(), "peer Node cohort changed during supervision")
        return identities

    def decision_pod(previous, expected_ds, phase, *, predelete_peers=None):
        before_delete = predelete_peers is None
        before = read_same_pod(previous)
        if before_delete:
            observed_ds, _ = lab_daemonset_authority(expected_ds, phase)
            peers = peer_census(observed_ds, before, get("-n", "kube-system", "get", "pods", "-l", selector)["items"])
            recheck_node_census()
            validate_consumers_absent()
        inventory_fio_quiescent()
        if holds:
            verify_consumer_holds()
            lab_authority(expected_ds, phase)
            verify_consumer_holds()
        revisions, replica_sets = get(*CSI_REVISIONS), get(*CSI_CONTROL_REPLICA_SETS)
        observed_ds, pins, workloads = lab_authority(expected_ds, phase)
        account = rc1_node_account(observed_ds["spec"]["template"]["spec"])
        proof = rc1_binding_authority(kc, get, observed_ds, revision_hash, account, (args.node,))
        if not before_delete:
            require_rc1_node_pod(before, account, proof["serviceAccountAutomount"])
        pod = read_same_pod(before)
        version = pod["metadata"].get("resourceVersion")
        require(
            nonempty_text(version) and pod == before,
            f"node pod changed during {phase}",
        )
        recheck_node_census()
        nodes, controls = rc1_rollout_pods(get(*CSI_ROLLOUT_PODS), workloads["controller"])
        check_rollout_control_pods(workloads, revisions, replica_sets, {"items": controls}, candidate)
        current = [item for item in nodes if item["spec"].get("nodeName") == args.node]
        require(len(current) == 1 and all(current[0][key] == pod[key] for key in ("metadata", "spec", "status")),
                f"node pod changed during {phase}")
        if before_delete:
            require(pod_ready(current[0]), "approved pod is no longer Ready")
        final_peers = peer_census(observed_ds, pod, nodes, check_counts=before_delete)
        if before_delete:
            require(final_peers == peers, "peer pods changed during drain validation")
        else:
            require(all(item["metadata"]["uid"] != receipt["nodePodUID"] for item in nodes),
                    "old node pod remains")
            require(final_peers == {**predelete_peers, args.node: pod["metadata"]["uid"]},
                    "peer pods changed during replacement")
        return current[0], observed_ds, pins, final_peers

    ds, node_pins = daemonset_evidence()
    if rc1:
        require_rollout_minor(get("version")["serverVersion"]["gitVersion"], TARGETS[args.context][1])
        frozen_authority, ds, _, _ = read_lab_authority(ds, "initial read")
    pod, admitted_nodes = live_pod(ds)
    validate_drain(
        receipt,
        candidate,
        args.context,
        args.node,
        pod["metadata"]["uid"],
        dt.datetime.now(dt.timezone.utc),
    )
    holds = consumer_holds() if rc1 else {}
    validate_consumers_absent()
    # Recheck both external authority and original evidence expiry after all consumer awaits.
    current_ds, _ = daemonset_evidence()
    current_pod, current_nodes = live_pod(current_ds)
    require(
        current_ds["metadata"]["uid"] == ds["metadata"]["uid"]
        and current_ds["metadata"]["resourceVersion"]
        == ds["metadata"]["resourceVersion"],
        "daemonset changed during drain validation",
    )
    if rc1:
        require(current_nodes == admitted_nodes, "peer Node identities changed during supervision")
        require_rollout_minor(get("version")["serverVersion"]["gitVersion"], TARGETS[args.context][1])
        pod, _, _, predelete_peers = decision_pod(current_pod, ds, "drain validation")
        validate_original_pod(pod, receipt, revision_hash, rc1=True)
        require(
            pod["metadata"]["labels"]["controller-revision-hash"]
            == current_pod["metadata"]["labels"]["controller-revision-hash"],
            "approved pod revision changed",
        )
    else:
        validate_consumers_absent()
        release = get(*CSI_HELM_RELEASE)
        version, _, _ = require_rollout_helm_release(release, candidate, rc1=False)
        require_legacy_resolved_chart(release, version, get)
        pod = read_same_pod(current_pod)
        validate_original_pod(pod, receipt, revision_hash, rc1=False)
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
    if rc1:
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
            stdout=subprocess.PIPE if rc1 else None,
            check=True,
            timeout=20,
        )
        if rc1:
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
        try:
            while True:
                pods = get("-n", "kube-system", "get", "pods", "-l", selector)["items"]
                if rc1:
                    require_fresh_drain(receipt, dt.datetime.now(dt.timezone.utc), "RC3 inventory fio quiescence evidence expired")
                    verify_consumer_holds()
                    _, node_pins = lab_daemonset_authority(ds, "replacement")
                    recheck_node_census()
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
                    replacement = None
                if rc1 and replacement is not None:
                    observed, approved_ds, node_pins, _ = decision_pod(
                        replacement, ds, "replacement", predelete_peers=predelete_peers
                    )
                    pods = [observed]
                    replacement = replacement_ready(
                        pods,
                        receipt["nodePodUID"], approved_ds["metadata"]["uid"], args.node,
                        revision_hash, candidate, node_pins,
                    )
                    require_fresh_drain(receipt, dt.datetime.now(dt.timezone.utc), "mount/process evidence expired")
                    if not daemonset_peer_counts_ready(approved_ds, args.context, rc1=True):
                        replacement = None
                if replacement is not None:
                    action["replacementUID"] = replacement["metadata"]["uid"]
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "replacement not verified within 30m; stop and retain evidence"
                    )
                time.sleep(5)
        except ExpiredDrainEvidence:
            observed_pods = []
            for item in pods:
                if item["spec"].get("nodeName") != args.node:
                    continue
                meta = item["metadata"]
                observed_pods.append({
                    "name": meta["name"], "uid": meta["uid"], "resourceVersion": meta.get("resourceVersion"),
                    "revision": meta.get("labels", {}).get("controller-revision-hash"),
                    "phase": item.get("status", {}).get("phase"), "ready": pod_ready(item),
                    "terminating": bool(meta.get("deletionTimestamp")),
                })
            print(json.dumps({
                **action, "replacementVerified": False, "observedNodePods": observed_pods,
                "nextGate": "Stop and retain the rollout freeze, consumer holds and observed state for operator review.",
            }), file=sys.stderr, flush=True)
            raise
        action["nextGate"] = (
            "Verify mount ownership, CSI registration and disposable read/write; restore only named consumers, then obtain approval for the next node."
        )
    print(json.dumps(action, indent=2))


if __name__ == "__main__":
    main()
