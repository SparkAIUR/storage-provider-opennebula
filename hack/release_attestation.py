"""Compact qualification documents and their GitHub approval binding."""

import argparse
import datetime as dt
import fnmatch
import hashlib
import io
import os
import re
import stat
import subprocess
import zipfile
from pathlib import Path

import qualification_projection as qp
import upgrade_evidence as ue
from check_committed_chart import RC1_IMAGE_REFS, RC1_PLATFORM_DIGESTS, RC1_TREE
from evidence_input import EvidenceError, canonical_json, require, strict_json_loads
from release_version import parse_release_tag

REPO = "SparkAIUR/storage-provider-opennebula"
REF = "refs/heads/release/csi-0.6.0"
BRANCH = REF.removeprefix("refs/heads/")
KIND = "OpenNebulaNativeQualificationAttestation/v1"
MAX_COMPACT_BYTES = 16 * 1024
FILE = "qualification-attestation.json"
QUALIFY_ENV = "csi-native-qualification"
PROMOTE_ENV = "csi-stable-promotion"
INLINE = {"candidate_json", "qualification_json", "restricted_evidence_sha256", "projection_sha256"}
INLINE_FILES = ("candidate.json", "native-projection.json")
ARTIFACT = "native-qualification-1"
HASH_FIELDS = (
    "projectedCandidateSHA256", "projectedEvidenceSHA256", "restrictedCandidateSHA256",
    "restrictedEvidenceSHA256",
)
PASSED = qp.Leaf("passed", lambda value: value == "passed")
DOCUMENT = {
    "kind": qp.Leaf(KIND, lambda value: value == KIND),
    "dispatchRef": qp.Leaf("protected workflow branch", lambda value: value == BRANCH),
    "inlinePayloadCharacters": qp.Leaf("oversized inline payload", lambda value:
                                        type(value) is int and value > qp.DISPATCH_LIMIT),
    "candidate": {
        "sourceCommit": qp.SHA1, "sourceTree": qp.SHA1, "chartVersion": qp.CHART_VERSION,
        "chartArchiveSHA256": qp.HASH, "images": qp.Map(qp.NAME, qp.PIN),
        "resolvedImageDigests": qp.Optional(qp.Map(qp.PIN, [qp.OCI], nonempty=False)),
    },
    "providerVersion": qp.PROVIDER_VERSION,
    "clusters": {cluster: {
        "observationStartedAt": qp.TIME, "observationEndedAt": qp.TIME,
        "capturedAt": qp.TIME, "captureCompletedAt": qp.TIME,
        "gates": dict.fromkeys(ue.NATIVE_GATES, PASSED),
    } for cluster in qp.CLUSTER_ORDER},
    "provenance": dict.fromkeys(HASH_FIELDS, qp.HASH),
}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def load(data):
    require(len(data) <= MAX_COMPACT_BYTES, "compact attestation exceeds 16 KiB")
    doc = strict_json_loads(data)
    qp.check(doc, DOCUMENT)
    require(data == canonical_json(doc).encode(), "compact attestation must use canonical JSON")
    candidate = doc["candidate"]
    require((candidate["sourceCommit"], candidate["sourceTree"], candidate["chartVersion"],
             candidate["chartArchiveSHA256"], doc["providerVersion"]) ==
            (ue.RC1_SOURCE_COMMIT, RC1_TREE, ue.RC1_CHART_VERSION, ue.RC1_ARCHIVE_SHA256, "7.4.2"),
            "compact attestation differs from the approved RC1")
    images = candidate["images"]
    require(ue.PACKAGED_IMAGE_NAMES <= images.keys(), "compact attestation is missing packaged image pins")
    ue.require_shared_driver_image(images)
    pin = images["opennebula-csi"]
    require(pin in RC1_IMAGE_REFS and
            set(candidate.get("resolvedImageDigests", {}).get(pin, [])) <= RC1_PLATFORM_DIGESTS,
            "compact attestation driver differs from published RC1")
    previous_end = None
    for cluster in qp.CLUSTER_ORDER:
        row = doc["clusters"][cluster]
        begin, end, capture, completed = map(dt.datetime.fromisoformat, (
            row["observationStartedAt"], row["observationEndedAt"], row["capturedAt"], row["captureCompletedAt"],
        ))
        require(begin <= capture <= completed <= end <= dt.datetime.now(dt.timezone.utc) and
                end - begin >= dt.timedelta(hours=24) and end - capture <= dt.timedelta(minutes=5)
                and (previous_end is None or previous_end <= begin), "invalid qualification observation window")
        previous_end = end
    return doc


def build(receipt_bytes, candidate, ref):
    projected_candidate, projected = qp.project(receipt_bytes, candidate)
    cb = canonical_json(projected_candidate).encode()
    pb = canonical_json(projected).encode()
    inputs = qp.dispatch_inputs(cb, pb, projected["restrictedEvidenceSHA256"])
    doc = {
        "kind": KIND, "dispatchRef": ref, "inlinePayloadCharacters": qp.dispatch_input_size(ref, inputs),
        "candidate": {key: projected_candidate[key] for key in (
            "sourceCommit", "sourceTree", "chartVersion", "images", "resolvedImageDigests"
        ) if key in projected_candidate},
        "providerVersion": projected["providerVersion"],
        "clusters": {},
        "provenance": {
            "projectedCandidateSHA256": sha(cb), "projectedEvidenceSHA256": sha(pb),
            "restrictedCandidateSHA256": projected["restrictedCandidateSHA256"],
            "restrictedEvidenceSHA256": projected["restrictedEvidenceSHA256"],
        },
    }
    doc["candidate"]["chartArchiveSHA256"] = candidate["chartArchiveSHA256"]
    for cluster, row in projected["clusters"].items():
        doc["clusters"][cluster] = {
            "observationStartedAt": row["observationStartedAt"], "observationEndedAt": row["observationEndedAt"],
            "capturedAt": row["readback"]["capturedAt"], "captureCompletedAt": row["readback"]["captureCompletedAt"],
            "gates": {name: result["result"] for name, result in row["tests"].items()},
        }
    data = canonical_json(doc).encode()
    load(data)
    return data


def api(path):
    return subprocess.check_output(["gh", "api", f"repos/{REPO}/{path}"], timeout=60)


def api_json(path):
    return strict_json_loads(api(path))


def require_environment(name, target_ref=REF):
    config = api_json(f"environments/{name}")
    rules = [rule for rule in config["protection_rules"] if rule["type"] == "required_reviewers"]
    policy = config["deployment_branch_policy"]
    require(len(rules) == 1 and rules[0]["reviewers"] and rules[0]["prevent_self_review"] is True
            and config["can_admins_bypass"] is False and policy["custom_branch_policies"] is True,
            "release environment protections differ")
    branches = api_json(f"environments/{name}/deployment-branch-policies")["branch_policies"]
    if target_ref == REF:
        require(len(branches) == 1 and branches[0]["name"] == BRANCH and branches[0].get("type") == "branch",
                "release environment branch policy differs")
    else:
        tag_name = target_ref.removeprefix("refs/tags/")
        require(any(entry.get("type") == "tag" and fnmatch.fnmatchcase(tag_name, entry.get("name", ""))
                    for entry in branches),
                "release environment tag policy differs")
    return config["id"]


def positive_id(value):
    require(isinstance(value, str) and re.fullmatch(r"[1-9][0-9]{0,18}", value), "invalid GitHub identity")
    return int(value)


def require_run(run_id, *, successful, ref=REF):
    run = api_json(f"actions/runs/{run_id}")
    attempt = api_json(f"actions/runs/{run_id}/attempts/1")
    workflow_path = ".github/workflows/native-qualification.yaml"
    require(run["id"] == attempt["id"] == run_id and run["run_attempt"] == attempt["run_attempt"] == 1,
            "qualification requires a fresh first-attempt dispatch")
    if ref == REF:
        allowed_suffixes = ("", BRANCH, REF)
        allowed_branches = (BRANCH,)
    else:
        tag_name = ref.removeprefix("refs/tags/")
        allowed_suffixes = ("", tag_name, ref)
        allowed_branches = (tag_name, None, "")
    for item in (run, attempt):
        path, _, suffix = item["path"].partition("@")
        require(path == workflow_path and suffix in allowed_suffixes
                and item["head_branch"] in allowed_branches and item["head_sha"] == os.environ["GITHUB_SHA"]
                and item["event"] == "workflow_dispatch"
                and item["repository"]["full_name"] == item["head_repository"]["full_name"] == REPO,
                "qualification run differs from the protected workflow")
    if successful:
        require(run["status"] == attempt["status"] == "completed"
                and run["conclusion"] == attempt["conclusion"] == "success", "qualification run did not succeed")
    return run


def require_review(run, environment_id, digest=None):
    reviews = api_json(f"actions/runs/{run['id']}/approvals")
    approvals = [entry for entry in reviews if any(env["id"] == environment_id for env in entry["environments"])]
    require(len(approvals) == 1, "qualification review is missing or ambiguous")
    approval = approvals[0]
    require(approval["state"] == "approved" and approval["user"]["type"] == "User"
            and approval["user"]["id"] not in (run["actor"]["id"], run["triggering_actor"]["id"]),
            "qualification review is not independent")
    if digest is not None:
        require(approval["comment"] == f"attempt=1 qualification-attestation-sha256={digest}",
                "qualification approval does not bind the attestation")


def read_dispatch(path, *, target_ref=REF):
    inputs = strict_json_loads(path.read_bytes())["inputs"]
    require(isinstance(inputs, dict) and set(inputs) <= INLINE | {"attestation_json"}
            and all(isinstance(value, str) for value in inputs.values()), "invalid dispatch input fields")
    active = {key: value for key, value in inputs.items() if value}
    if target_ref == REF and set(active) == {"attestation_json"}:
        data = active["attestation_json"].encode()
        return {FILE: data}, load(data)["candidate"], sha(data)
    require(set(active) == INLINE, "supply exactly one complete qualification evidence form")
    cb, pb = (active[key].encode() for key in ("candidate_json", "qualification_json"))
    approval = {key: active[key] for key in ("restricted_evidence_sha256", "projection_sha256")}
    _, candidate = qp.load_public(pb, cb, approval_bytes=canonical_json(approval).encode())
    checked_ref = BRANCH if target_ref == REF else target_ref.removeprefix("refs/tags/")
    qp.checked_dispatch_inputs(checked_ref, cb, pb, active["restricted_evidence_sha256"])
    return dict(zip(INLINE_FILES, (cb, pb))), candidate, None


def read_artifact(run, artifact_id, digest):
    require(ue.OCI_DIGEST.fullmatch(digest), "invalid qualification artifact digest")
    item = api_json(f"actions/artifacts/{artifact_id}")
    origin = item["workflow_run"]
    require(item["id"] == artifact_id and item["name"] == ARTIFACT and item["expired"] is False
            and item["digest"] == digest and origin["id"] == run["id"]
            and origin["repository_id"] == origin["head_repository_id"] == run["repository"]["id"]
            and origin["head_sha"] == run["head_sha"] and origin["head_branch"] == BRANCH
            and 0 < item["size_in_bytes"] <= 1024 * 1024,
            "qualification artifact metadata differs")
    data = api(f"actions/artifacts/{artifact_id}/zip")
    require("sha256:" + sha(data) == digest, "qualification artifact bytes differ")
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        entries = archive.infolist()
        names = sorted(entry.filename for entry in entries)
        require(names in ([FILE], sorted(INLINE_FILES)), "unexpected qualification artifact files")
        require(all(not entry.is_dir() and stat.S_IFMT(entry.external_attr >> 16) in (0, stat.S_IFREG)
                    and 0 < entry.file_size <= qp.DISPATCH_LIMIT for entry in entries),
                "invalid qualification artifact entry")
        return {entry.filename: archive.read(entry) for entry in entries}


def parse_candidate_tag_ref(ref):
    if not isinstance(ref, str) or not ref.startswith("refs/tags/"):
        return None
    try:
        release = parse_release_tag(ref.removeprefix("refs/tags/"))
    except ValueError:
        return None
    if release.stable or release.target is None:
        return None
    return release


def review_current_dispatch(output, *, preflight):
    ref = os.environ["GITHUB_REF"]
    attempt = os.environ["GITHUB_RUN_ATTEMPT"]
    release = parse_candidate_tag_ref(ref)
    if ref == REF:
        require(attempt == "1", "qualification requires first dispatch on the protected branch")
        files, candidate, digest = read_dispatch(Path(os.environ["GITHUB_EVENT_PATH"]))
        require(candidate["sourceCommit"] == ue.RC1_SOURCE_COMMIT, "qualification requires the approved RC1")
    elif release is not None:
        require(attempt == "1", "qualification requires first dispatch on the protected candidate tag")
        files, candidate, digest = read_dispatch(Path(os.environ["GITHUB_EVENT_PATH"]), target_ref=ref)
        require(
            candidate["chartVersion"] == release.tag.removeprefix("v")
            and candidate["chartVersion"] != ue.RC1_CHART_VERSION
            and candidate["sourceCommit"] == os.environ["GITHUB_SHA"],
            "candidate qualification tag does not match source commit and chart version",
        )
    else:
        raise EvidenceError("qualification requires first dispatch on the protected branch")
    if preflight:
        if digest:
            with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
                summary.write(f"Required reviewer comment\n\n`attempt=1 qualification-attestation-sha256={digest}`\n")
        return
    run = require_run(positive_id(os.environ["GITHUB_RUN_ID"]), successful=False, ref=ref)
    require_review(run, require_environment(QUALIFY_ENV, target_ref=ref), digest)
    output.mkdir()
    for name, data in files.items():
        (output / name).write_bytes(data)
    (output.parent / "qualified-candidate.json").write_text(canonical_json(candidate))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("preflight", "record"))
    args = parser.parse_args()
    try:
        review_current_dispatch(Path("qualification"), preflight=args.command == "preflight")
    except EvidenceError as exc:
        parser.exit(1, f"{exc}\n")
    except (KeyError, ValueError, TypeError, OSError, subprocess.SubprocessError):
        parser.exit(1, "qualification inputs or GitHub readback could not be verified\n")


if __name__ == "__main__":
    main()
