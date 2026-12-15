#!/usr/bin/env python3
"""Public-safe projection of restricted native qualification evidence.

The restricted `OpenNebulaNativeQualification/v1` receipt and its candidate stay
in operator custody. `project` validates them in full, then emits:

* a projected candidate and an `OpenNebulaNativeQualificationProjection/v1`
  receipt that keep only the fields the stable validator consumes. Cluster,
  workload and pod UIDs, node names, revision hashes, workload names and
  quarantine inventories become opaque per-receipt aliases such as `uid-3`, so
  equality, difference, ownership and cardinality checks still hold. Commands,
  artifact URIs and operator approval are reduced to approved hashes.
  Runtime image IDs become `<candidate repository>@<runtime digest>`.
* bindings to the restricted originals: the raw-byte SHA-256 of the receipt
  file and the canonical candidate SHA-256 that receipt already approved.

`validate_public` enforces an exact-key allowlist with typed leaves before it
runs the same stable validation, so raw or unexpected fields never pass. The
`summary` output carries no readback at all and is the only qualification asset
attached to a public stable release. Reads local files only.
"""

import datetime as dt
import hashlib
import json
import re

import upgrade_evidence as ue
from evidence_input import canonical_json
from release_version import OPENNEBULA_74_PROVIDER_VERSION, parse_candidate_chart_version

PROJECTION_KIND = "OpenNebulaNativeQualificationProjection/v1"
SUMMARY_KIND = "OpenNebulaNativeQualificationSummary/v1"
RESTRICTED_KIND = "OpenNebulaNativeQualification/v1"
CLUSTER_ORDER = tuple(ue.TARGETS)
DNS_LABEL = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?")


def canonical_sha256(value):
    return hashlib.sha256(canonical_json(value).encode()).hexdigest()


class Aliases:
    """Deterministic first-seen aliases per namespace; reveals only cardinality."""

    def __init__(self):
        self.tables = {}

    def __call__(self, namespace, value):
        ue.require(
            isinstance(value, str) and value != "",
            f"restricted {namespace} identity missing",
        )
        table = self.tables.setdefault(namespace, {})
        return table.setdefault(value, f"{namespace}-{len(table) + 1}")


# ---------------------------------------------------------------------------
# Projection


def _owners(alias, refs):
    return [
        {"uid": alias("uid", r["uid"]), "controller": True}
        for r in refs
        if r.get("controller") is True
    ]


def _pick(source, keys):
    return {k: source[k] for k in keys if k in source}


def _containers(containers):
    return [{"name": name, "image": container["image"]} for name, container in containers.items()]


def _pod(alias, pod, images, *, node, controller=False):
    containers, statuses = ue.pod_containers(pod)
    meta = pod["metadata"]
    out_meta = {"uid": alias("uid", meta["uid"])}
    if node or controller:
        revision = meta.get("labels", {}).get("controller-revision-hash")
        if revision is not None:
            out_meta["labels"] = {"controller-revision-hash": alias("revision", revision)}
    if "ownerReferences" in meta:
        out_meta["ownerReferences"] = _owners(alias, meta["ownerReferences"])
    spec = {"containers": _containers(containers)}
    if node:
        spec["nodeName"] = alias("node", pod["spec"]["nodeName"])
    status = {
        "phase": pod["status"]["phase"],
        "conditions": [
            _pick(condition, ("type", "status"))
            for condition in ue.pod_ready_conditions(pod)
        ],
        "containerStatuses": [],
    }
    for name, observed in statuses.items():
        repository = images[name].rsplit("@", 1)[0]
        status["containerStatuses"].append({
            "name": name,
            "ready": observed["ready"],
            "imageID": repository + "@" + ue.runtime_digest(observed["imageID"]),
        })
    return {"metadata": out_meta, "spec": spec, "status": status}


def _workload(alias, workload, *, inventory=False):
    meta = workload["metadata"]
    containers = ue.containers_by_name(workload["spec"]["template"]["spec"]["containers"])
    spec = {"template": {"spec": {"containers": _containers(containers)}}}
    if "replicas" in workload["spec"]:
        spec["replicas"] = workload["spec"]["replicas"]
    fields = ("observedGeneration", "readyReplicas")
    status = _pick(workload["status"], (*fields, "updatedReplicas") if inventory else fields)
    if not inventory and "updateRevision" in workload["status"]:
        status["updateRevision"] = alias("revision", workload["status"]["updateRevision"])
    return {
        "metadata": {"uid": alias("uid", meta["uid"]), "generation": meta["generation"]},
        "spec": spec,
        "status": status,
    }


def _flux(obj, keep_revision):
    status = _pick(obj["status"], ("observedGeneration",))
    if "conditions" in obj["status"]:
        status["conditions"] = [
            {"type": c["type"], "status": c["status"]}
            for c in obj["status"]["conditions"]
            if c.get("type") == "Ready"
        ]
    if keep_revision and "lastAttemptedRevision" in obj["status"]:
        status["lastAttemptedRevision"] = obj["status"]["lastAttemptedRevision"]
    return {"metadata": {"generation": obj["metadata"]["generation"]}, "status": status}


DS_STATUS = (
    "observedGeneration",
    "desiredNumberScheduled",
    "updatedNumberScheduled",
    "numberReady",
    "numberAvailable",
    "numberUnavailable",
    "numberMisscheduled",
)


def _control_owner_uids(bundle):
    return {
        owner["uid"]
        for pod in bundle["controlPods"]["items"]
        for owner in pod["metadata"].get("ownerReferences", [])
        if owner.get("controller") is True
    }


def _readback(alias, bundle, images, binding, expected_revision):
    ds = bundle["daemonset"]
    ds_name = ds["metadata"]["name"]
    ds_uid = ds["metadata"]["uid"]
    projected_ds = {
        "metadata": {
            "uid": alias("uid", ds_uid),
            "name": alias("name", ds_name),
            "generation": ds["metadata"]["generation"],
        },
        "spec": {"updateStrategy": {"type": ds["spec"]["updateStrategy"]["type"]}},
        "status": _pick(ds["status"], DS_STATUS),
    }
    revisions = []
    for revision in bundle["revisions"]["items"]:
        meta = revision["metadata"]
        if meta["name"] != f"{ds_name}-{expected_revision}":
            continue
        revisions.append(
            {
                "metadata": {
                    "name": alias("name", ds_name) + "-" + alias("revision", expected_revision),
                    "ownerReferences": _owners(alias, meta["ownerReferences"]),
                }
            }
        )
    replica_sets = []
    replicasets_by_uid = {rs["metadata"]["uid"]: rs for rs in bundle["replicaSets"]["items"]}
    control_owners = _control_owner_uids(bundle)
    for rs in bundle["replicaSets"]["items"]:
        uid = rs["metadata"]["uid"]
        if uid not in control_owners:
            continue
        meta = {"uid": alias("uid", uid)}
        if "ownerReferences" in rs["metadata"]:
            meta["ownerReferences"] = _owners(alias, rs["metadata"]["ownerReferences"])
        replica_sets.append({"metadata": meta})
    controller_uid = bundle["controller"]["metadata"]["uid"]
    return {
        "capturedAt": bundle["capturedAt"],
        "candidateSHA256": binding,
        "cluster": bundle["cluster"],
        "clusterUID": alias("uid", bundle["clusterUID"]),
        "kubernetesVersion": ue.kubernetes_minor(bundle["kubernetesVersion"]),
        "daemonset": projected_ds,
        "revisions": {"items": revisions},
        "replicaSets": {"items": replica_sets},
        "nodePods": {"items": [_pod(alias, p, images, node=True) for p in bundle["nodePods"]["items"]]},
        "controlPods": {"items": [
            _pod(
                alias, pod, images, node=False,
                controller=ue.control_pod_workload_uid(pod, replicasets_by_uid) == controller_uid,
            )
            for pod in bundle["controlPods"]["items"]
        ]},
        "controller": _workload(alias, bundle["controller"]),
        "inventory": _workload(alias, bundle["inventory"], inventory=True),
        "helmRelease": _flux(bundle["helmRelease"], True),
        "kustomization": _flux(bundle["kustomization"], False),
        "registrationVerified": bundle["registrationVerified"],
        "readWriteVerified": bundle["readWriteVerified"],
        "quarantineExceptions": alias(
            "quarantine", canonical_json(bundle["quarantineExceptions"])
        ),
    }


def _qualification_images(receipt):
    names = set(ue.PACKAGED_IMAGE_NAMES)
    observed = {}
    for result in receipt["clusters"].values():
        bundle = result["readback"]
        for pod in bundle["nodePods"]["items"] + bundle["controlPods"]["items"]:
            containers, statuses = ue.pod_containers(pod)
            names.update(containers)
            for name, container in containers.items():
                observed.setdefault(container["image"], set()).add(
                    ue.runtime_digest(statuses[name]["imageID"])
                )
    return names, observed


def project(receipt_bytes, candidate):
    """Validate the restricted originals in full, then return (candidate, receipt) projections."""
    receipt = ue.strict_json_loads(receipt_bytes)
    ue.require(receipt.get("kind") == RESTRICTED_KIND, "restricted native receipt required")
    ue.validate_receipt(receipt, candidate, stable=True)
    alias = Aliases()
    restricted_candidate = canonical_sha256(candidate)
    required_images, observed = _qualification_images(receipt)
    images = {name: pin for name, pin in candidate["images"].items() if name in required_images}
    ue.require("chartArchiveSHA256" in candidate, "candidate chartArchiveSHA256 required")
    projected_candidate = {
        "sourceCommit": candidate["sourceCommit"],
        "sourceTree": candidate["sourceTree"],
        "images": images,
        "chartVersion": candidate["chartVersion"],
        "chartArchiveSHA256": candidate["chartArchiveSHA256"],
        "clusterUIDs": {c: alias("uid", candidate["clusterUIDs"][c]) for c in CLUSTER_ORDER},
        "nodeRevisions": {c: alias("revision", candidate["nodeRevisions"][c]) for c in CLUSTER_ORDER},
        "quarantineExceptions": {
            c: alias("quarantine", canonical_json(candidate["quarantineExceptions"][c]))
            for c in CLUSTER_ORDER
        },
        "restrictedCandidateSHA256": restricted_candidate,
    }
    if "resolvedImageDigests" in candidate:
        platform_digests = {}
        for pin, aliases in candidate["resolvedImageDigests"].items():
            used = [digest for digest in aliases if digest in observed.get(pin, ())]
            if used:
                platform_digests[pin] = used
        projected_candidate["resolvedImageDigests"] = platform_digests
    binding = canonical_sha256(projected_candidate)
    projected = {
        "kind": PROJECTION_KIND,
        "sourceCommit": receipt["sourceCommit"],
        "sourceTree": receipt["sourceTree"],
        "images": dict(images),
        "candidateSHA256": binding,
        "providerVersion": receipt["providerVersion"],
        "restrictedEvidenceSHA256": hashlib.sha256(receipt_bytes).hexdigest(),
        "restrictedCandidateSHA256": restricted_candidate,
        "clusters": {},
    }
    for cluster in CLUSTER_ORDER:
        result = receipt["clusters"][cluster]
        projected["clusters"][cluster] = {
            "result": result["result"],
            "observationStartedAt": result["observationStartedAt"],
            "observationEndedAt": result["observationEndedAt"],
            "disposableVolumesOnly": result["disposableVolumesOnly"],
            "readback": _readback(
                alias, result["readback"], images, binding,
                candidate["nodeRevisions"][cluster],
            ),
            "tests": {
                gate: {
                    "result": result["tests"][gate]["result"],
                    "commandsSHA256": canonical_sha256(result["tests"][gate]["commands"]),
                    "backendReceiptsSHA256": result["tests"][gate]["backendReceiptsSHA256"],
                    "artifactURISHA256": hashlib.sha256(
                        result["tests"][gate]["artifactURI"].encode()
                    ).hexdigest(),
                }
                for gate in ue.NATIVE_GATES
            },
        }
        if candidate["sourceCommit"] == ue.RC1_SOURCE_COMMIT:
            bundle = result["readback"]
            current = ue.require_rc1_native_readback(
                bundle, candidate, dt.datetime.fromisoformat(bundle["capturedAt"]),
                dt.datetime.fromisoformat(result["observationEndedAt"]), False,
            )
            projected["clusters"][cluster]["readback"].update(
                captureCompletedAt=bundle["captureCompletedAt"],
                chartArchiveSHA256=candidate["chartArchiveSHA256"],
                inventoryReplicaSetUID=alias("uid", current),
            )
    validate_public(projected, projected_candidate)
    return projected_candidate, projected


# ---------------------------------------------------------------------------
# Exact-key allowlist


class Leaf:
    def __init__(self, label, check):
        self.label, self.check = label, check


def _str(pattern):
    return lambda v: isinstance(v, str) and pattern.fullmatch(v) is not None


def _alias(namespace):
    pattern = re.compile(rf"{namespace}-[1-9][0-9]*")
    return Leaf(namespace + " alias", _str(pattern))


def _timestamp(value):
    if not isinstance(value, str):
        return False
    try:
        return dt.datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def _candidate_version(value):
    try:
        return parse_candidate_chart_version(value) is not None
    except ValueError:
        return False


INT = Leaf("non-negative integer", lambda v: type(v) is int and v >= 0)
BOOL = Leaf("boolean", lambda v: type(v) is bool)
HASH = Leaf("sha256 hex", _str(ue.SHA256_HEX))
SHA1 = Leaf("git object id", _str(ue.SHA))
PIN = Leaf("digest-pinned image", _str(ue.IMAGE_REFERENCE))
OCI = Leaf("sha256 digest", _str(ue.OCI_DIGEST))
NAME = Leaf("container name", _str(DNS_LABEL))
TIME = Leaf("timezone-aware timestamp", _timestamp)
CLUSTER = Leaf("target cluster", lambda v: v in CLUSTER_ORDER)
RESULT = Leaf("result", lambda v: v in ("passed", "failed"))
PHASE = Leaf("pod phase", lambda v: v in ("Pending", "Running", "Succeeded", "Failed", "Unknown"))
STRATEGY = Leaf("update strategy", lambda v: v in ("OnDelete", "RollingUpdate"))
READY = Leaf("Ready condition", lambda v: v == "Ready")
CONDITION = Leaf("condition status", lambda v: v in ("True", "False", "Unknown"))
KUBE = Leaf("Kubernetes version", _str(ue.KUBERNETES_MINOR))
PROVIDER_VERSION = Leaf("OpenNebula patch", _str(OPENNEBULA_74_PROVIDER_VERSION))
CHART_VERSION = Leaf("release candidate version", _candidate_version)
REVISION_NAME = Leaf("revision name", _str(re.compile(r"name-[1-9][0-9]*-revision-[1-9][0-9]*")))


class Optional:
    def __init__(self, spec):
        self.spec = spec


class Map:
    """Variable keys: every key matches `key`, every value matches `value`."""

    def __init__(self, key, value, nonempty=True):
        self.key, self.value, self.nonempty = key, value, nonempty


def check(value, spec, path="$"):
    if isinstance(spec, Leaf):
        ue.require(spec.check(value), f"{path}: expected {spec.label}")
    elif isinstance(spec, Map):
        ue.require(isinstance(value, dict), f"{path}: expected object")
        ue.require(value or not spec.nonempty, f"{path}: expected entries")
        for key, item in value.items():
            ue.require(spec.key.check(key), f"{path}: unapproved key")
            check(item, spec.value, f"{path}[]")
    elif isinstance(spec, list):
        ue.require(isinstance(value, list), f"{path}: expected list")
        for index, item in enumerate(value):
            check(item, spec[0], f"{path}[{index}]")
    elif isinstance(spec, dict):
        ue.require(isinstance(value, dict), f"{path}: expected object")
        allowed = set(spec)
        # Field names are not echoed: an unapproved name may itself be private.
        ue.require(set(value) <= allowed, f"{path}: unapproved field")
        for key, child in spec.items():
            if isinstance(child, Optional):
                if key in value:
                    check(value[key], child.spec, f"{path}.{key}")
            else:
                ue.require(key in value, f"{path}: missing field {key!r}")
                check(value[key], child, f"{path}.{key}")
    else:  # pragma: no cover - schema construction error
        raise TypeError(spec)


OWNER = {"uid": _alias("uid"), "controller": Leaf("controller true", lambda v: v is True)}
CONTAINERS = [{"name": NAME, "image": PIN}]
POD = {
    "metadata": {
        "uid": _alias("uid"),
        "labels": Optional({"controller-revision-hash": Optional(_alias("revision"))}),
        "ownerReferences": Optional([OWNER]),
    },
    "spec": {"containers": CONTAINERS},
    "status": {
        "phase": PHASE,
        "conditions": [{"type": READY, "status": CONDITION}],
        "containerStatuses": [{"name": NAME, "ready": BOOL, "imageID": PIN}],
    },
}
NODE_POD = {**POD, "spec": {**POD["spec"], "nodeName": _alias("node")}}
WORKLOAD = {
    "metadata": {"uid": _alias("uid"), "generation": INT},
    "spec": {"replicas": Optional(INT), "template": {"spec": {"containers": CONTAINERS}}},
    "status": {
        "observedGeneration": Optional(INT),
        "readyReplicas": Optional(INT),
    },
}
CONTROLLER = {
    **WORKLOAD,
    "status": {**WORKLOAD["status"], "updateRevision": Optional(_alias("revision"))},
}
INVENTORY = {**WORKLOAD, "status": {**WORKLOAD["status"], "updatedReplicas": Optional(INT)}}


def _flux_spec(with_revision):
    status = {
        "observedGeneration": Optional(INT),
        "conditions": Optional([{"type": READY, "status": CONDITION}]),
    }
    if with_revision:
        status["lastAttemptedRevision"] = Optional(CHART_VERSION)
    return {"metadata": {"generation": INT}, "status": status}


READBACK = {
    "capturedAt": TIME,
    "captureCompletedAt": Optional(TIME),
    "chartArchiveSHA256": Optional(HASH),
    "inventoryReplicaSetUID": Optional(_alias("uid")),
    "candidateSHA256": HASH,
    "cluster": CLUSTER,
    "clusterUID": _alias("uid"),
    "kubernetesVersion": KUBE,
    "daemonset": {
        "metadata": {"uid": _alias("uid"), "name": _alias("name"), "generation": INT},
        "spec": {"updateStrategy": {"type": STRATEGY}},
        "status": {k: Optional(INT) for k in DS_STATUS},
    },
    "revisions": {"items": [{"metadata": {"name": REVISION_NAME, "ownerReferences": [OWNER]}}]},
    "replicaSets": {"items": [{"metadata": {"uid": _alias("uid"), "ownerReferences": Optional([OWNER])}}]},
    "nodePods": {"items": [NODE_POD]},
    "controlPods": {"items": [POD]},
    "controller": CONTROLLER,
    "inventory": INVENTORY,
    "helmRelease": _flux_spec(True),
    "kustomization": _flux_spec(False),
    "registrationVerified": BOOL,
    "readWriteVerified": BOOL,
    "quarantineExceptions": _alias("quarantine"),
}
GATE = Leaf("native gate", lambda v: v in ue.NATIVE_GATES)
APPROVAL = {"restricted_evidence_sha256": HASH, "projection_sha256": HASH}
CANDIDATE = {
    "sourceCommit": SHA1,
    "sourceTree": SHA1,
    "images": Map(NAME, PIN),
    "chartVersion": CHART_VERSION,
    "chartArchiveSHA256": HASH,
    "clusterUIDs": Map(CLUSTER, _alias("uid")),
    "nodeRevisions": Map(CLUSTER, _alias("revision")),
    "quarantineExceptions": Map(CLUSTER, _alias("quarantine")),
    "resolvedImageDigests": Optional(Map(PIN, [OCI], nonempty=False)),
    "restrictedCandidateSHA256": HASH,
}
RECEIPT = {
    "kind": Leaf(PROJECTION_KIND, lambda v: v == PROJECTION_KIND),
    "sourceCommit": SHA1,
    "sourceTree": SHA1,
    "images": Map(NAME, PIN),
    "candidateSHA256": HASH,
    "providerVersion": PROVIDER_VERSION,
    "restrictedEvidenceSHA256": HASH,
    "restrictedCandidateSHA256": HASH,
    "clusters": Map(
        CLUSTER,
        {
            "result": RESULT,
            "observationStartedAt": TIME,
            "observationEndedAt": TIME,
            "disposableVolumesOnly": BOOL,
            "readback": READBACK,
            "tests": Map(
                GATE,
                {
                    "result": RESULT,
                    "commandsSHA256": HASH,
                    "backendReceiptsSHA256": HASH,
                    "artifactURISHA256": HASH,
                },
            ),
        },
    ),
}


def validate_public(receipt, candidate, *, restricted_sha256=None):
    """Exact-key projection check, restricted bindings, then the full stable contract."""
    check(candidate, CANDIDATE, "candidate")
    check(receipt, RECEIPT, "evidence")
    ue.require(
        receipt["restrictedCandidateSHA256"] == candidate["restrictedCandidateSHA256"],
        "projected candidate is bound to a different restricted candidate",
    )
    ue.require(
        set(receipt["clusters"]) == set(CLUSTER_ORDER),
        "stable qualification requires all target clusters",
    )
    for result in receipt["clusters"].values():
        bundle = result["readback"]
        for pod in bundle["nodePods"]["items"] + bundle["controlPods"]["items"]:
            _, statuses = ue.pod_containers(pod)
            for name, status in statuses.items():
                ue.require(
                    name in candidate["images"]
                    and status["imageID"].rsplit("@", 1)[0]
                    == candidate["images"][name].rsplit("@", 1)[0],
                    "projected runtime image ID is not normalized",
                )
    if restricted_sha256 is not None:
        ue.require(
            receipt["restrictedEvidenceSHA256"] == restricted_sha256,
            "projection is bound to different restricted evidence",
        )
    ue.validate_receipt(receipt, candidate, public=True)
    required_images, observed = _qualification_images(receipt)
    ue.require(set(candidate["images"]) == required_images, "public qualification contains unused image pins")
    ue.require(
        all(set(aliases) <= observed.get(pin, set())
            for pin, aliases in candidate.get("resolvedImageDigests", {}).items()),
        "public qualification contains unused platform digests",
    )
    for result in receipt["clusters"].values():
        bundle = result["readback"]
        ue.require(
            len(bundle["revisions"]["items"]) == 1,
            "projection must contain only the candidate node revision",
        )
        replica_sets = [item["metadata"]["uid"] for item in bundle["replicaSets"]["items"]]
        ue.require(
            len(replica_sets) == len(set(replica_sets))
            and set(replica_sets) <= _control_owner_uids(bundle),
            "projection must contain only referenced ReplicaSets",
        )
    return True


def load_public(receipt_bytes, candidate_bytes, *, approval_bytes=None):
    restricted_sha256 = None
    if approval_bytes is not None:
        approval = ue.strict_json_loads(approval_bytes)
        check(approval, APPROVAL, "approval")
        restricted_sha256 = approval["restricted_evidence_sha256"]
        ue.require(
            hashlib.sha256(receipt_bytes).hexdigest() == approval["projection_sha256"],
            "projection bytes differ from approved SHA-256",
        )
    receipt = ue.strict_json_loads(receipt_bytes)
    candidate = ue.strict_json_loads(candidate_bytes)
    validate_public(receipt, candidate, restricted_sha256=restricted_sha256)
    return receipt, candidate


DISPATCH_LIMIT = 65535


def dispatch_input_size(ref, inputs):
    payload = json.dumps({"ref": ref, "inputs": inputs}, ensure_ascii=False, separators=(",", ":"))
    payload = payload.translate({ord(char): f"\\u{ord(char):04x}" for char in "<>&\u2028\u2029"})
    return len(payload)


def dispatch_inputs(candidate_bytes, receipt_bytes, restricted_sha256):
    inputs = {
        "candidate_json": candidate_bytes.decode(),
        "qualification_json": receipt_bytes.decode(),
        "restricted_evidence_sha256": restricted_sha256,
        "projection_sha256": hashlib.sha256(receipt_bytes).hexdigest(),
    }
    return inputs


def checked_dispatch_inputs(ref, candidate_bytes, receipt_bytes, restricted_sha256):
    inputs = dispatch_inputs(candidate_bytes, receipt_bytes, restricted_sha256)
    ue.require(dispatch_input_size(ref, inputs) <= DISPATCH_LIMIT,
               "release-workflow blocker: dispatch payload exceeds 65535")
    return inputs


def summary(receipt_bytes, candidate_bytes, qualification_run):
    """Release asset: identity, outcomes and provenance hashes; no readback."""
    receipt, candidate = load_public(receipt_bytes, candidate_bytes)
    ue.require(
        isinstance(qualification_run, str) and re.fullmatch(r"[1-9][0-9]*", qualification_run),
        "qualification run ID required",
    )
    return {
        "kind": SUMMARY_KIND,
        "sourceCommit": receipt["sourceCommit"],
        "sourceTree": receipt["sourceTree"],
        "chartVersion": candidate["chartVersion"],
        "chartArchiveSHA256": candidate["chartArchiveSHA256"],
        "providerVersion": receipt["providerVersion"],
        "images": receipt["images"],
        "qualificationRun": int(qualification_run),
        "clusters": {
            cluster: {
                "result": result["result"],
                "observationStartedAt": result["observationStartedAt"],
                "observationEndedAt": result["observationEndedAt"],
                "gates": {gate: result["tests"][gate]["result"] for gate in ue.NATIVE_GATES},
            }
            for cluster, result in receipt["clusters"].items()
        },
        "provenance": {
            "projectedCandidateSHA256": hashlib.sha256(candidate_bytes).hexdigest(),
            "projectedEvidenceSHA256": hashlib.sha256(receipt_bytes).hexdigest(),
            "restrictedCandidateSHA256": receipt["restrictedCandidateSHA256"],
            "restrictedEvidenceSHA256": receipt["restrictedEvidenceSHA256"],
        },
    }
