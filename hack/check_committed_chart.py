#!/usr/bin/env python3
"""Match qualification evidence to the committed chart before publication steps."""

import argparse
import hashlib
import re
import subprocess
from pathlib import Path
from urllib.request import urlopen

import yaml

from evidence_input import EvidenceError, require, strict_json_loads
from release_version import parse_candidate_chart_version
from verify_registry_digest import manifest_digest


RC1_VERSION = "0.6.0-rc.1.one.7.4.2"
RC1_COMMIT = "af215b1d88f7132a7381109815d13fa39c403f40"
RC1_TREE = "928c527d9f90603cb62d504fdb417c9dfad56ef1"
RC1_CHART_SHA256 = "33e5d9a8eaf2e21ff08648124aa0b2df7bdf67bcdc2f03ba6eb63757efd675b4"
RC1_IMAGE_DIGEST = "sha256:d9c3b28650328b5b11889ae27d3d9ed68c3e7d08016b5e592b6570ca4de8b56f"
RC1_IMAGE_REFS = tuple(f"{repo}@{RC1_IMAGE_DIGEST}" for repo in (
    "ghcr.io/sparkaiur/opennebula-csi", "nudevco/opennebula-csi",
))
RC1_PLATFORM_DIGESTS = {
    "sha256:0f9331290d986d7b95454c56ab1ec9f8f17427d40d377f8de1040232bd568fbf",
    "sha256:0f47a1a9d1b07dbec1b77f9d1a7b89ec399fa31c78eebde53f1bf3b9b3168045",
}


def require_chart_identity(chart, version):
    candidate = parse_candidate_chart_version(version)
    require(
        isinstance(chart, dict)
        and chart.get("version") == version
        and chart.get("appVersion") == candidate.tag,
        "committed chart metadata differs from the qualified candidate",
    )
    return chart["version"]


def git_output(*args):
    return subprocess.check_output(
        ["git", "--no-replace-objects", *args], stderr=subprocess.DEVNULL, timeout=60,
    )


def resolve_published_rc1(evidence):
    require(
        (evidence["chartVersion"], evidence["sourceCommit"], evidence["sourceTree"])
        == (RC1_VERSION, RC1_COMMIT, RC1_TREE),
        "qualification is limited to the published OpenNebula 7.4.2 RC1 source",
    )
    pin = evidence["images"]["opennebula-csi"]
    require(pin in RC1_IMAGE_REFS, "qualified driver differs from the published RC1 image index")
    observed = evidence.get("resolvedImageDigests", {}).get(pin, [])
    require(set(observed) <= RC1_PLATFORM_DIGESTS, "qualified driver platform differs from published RC1")

    # Fetch objects only. The workflow and all verifier code stay at the trusted HEAD.
    git_output("fetch", "--no-tags", "--no-recurse-submodules", "origin", f"refs/tags/v{RC1_VERSION}")
    commit = git_output("rev-parse", "--verify", "FETCH_HEAD^{commit}").decode().strip()
    require(commit == RC1_COMMIT, "published RC1 tag differs from the approved commit")
    return commit


def verify_published_rc1_assets():
    url = (
        "https://github.com/SparkAIUR/storage-provider-opennebula/releases/download/"
        f"v{RC1_VERSION}/opennebula-csi-{RC1_VERSION}.tgz"
    )
    with urlopen(url, timeout=30) as response:
        chart = response.read(1024 * 1024 + 1)
    require(hashlib.sha256(chart).hexdigest() == RC1_CHART_SHA256, "published RC1 chart SHA-256 differs")
    for ref in RC1_IMAGE_REFS:
        descriptor = subprocess.check_output([
            "docker", "buildx", "imagetools", "inspect", ref, "--format", "{{json .Manifest}}",
        ], stderr=subprocess.DEVNULL, timeout=60)
        try:
            manifest_digest(descriptor, RC1_IMAGE_DIGEST)
        except ValueError as exc:
            raise EvidenceError("could not verify the published RC1 image index") from exc


def candidate_asset(tag, name):
    url = f"https://github.com/SparkAIUR/storage-provider-opennebula/releases/download/{tag}/{name}"
    limit = 1024 * 1024 if name.endswith(".tgz") else 4096
    with urlopen(url, timeout=30) as response:
        data = response.read(limit + 1)
    require(0 < len(data) <= limit, "invalid published asset size")
    return data


def verify_candidate_assets(evidence, ref):
    release = parse_candidate_chart_version(evidence["chartVersion"])
    require(ref == "refs/tags/" + release.tag and release.target and release.stable_version == "0.6.0"
            and evidence["chartVersion"] != RC1_VERSION, "candidate tag differs from qualification")
    git_output("fetch", "--no-tags", "--no-recurse-submodules", "origin", ref)
    require(git_output("rev-parse", "--verify", "FETCH_HEAD^{commit}").decode().strip()
            == evidence["sourceCommit"], "published tag differs from qualified candidate")
    chart = f"opennebula-csi-{release.tag[1:]}.tgz"
    assets = {name: candidate_asset(release.tag, name) for name in
              (chart, "image.txt", "source-commit.txt", "source-tree.txt")}
    digest = hashlib.sha256(assets[chart]).hexdigest()
    require(evidence.get("chartArchiveSHA256", digest) == digest, "published candidate archive differs")
    for name, field in (("source-commit.txt", "sourceCommit"), ("source-tree.txt", "sourceTree")):
        require(assets[name] == (evidence[field] + "\n").encode(), "published candidate source differs")
    pin = evidence["images"]["opennebula-csi"]
    repo, _, image_digest = pin.partition("@")
    require(repo in ("ghcr.io/sparkaiur/opennebula-csi", "nudevco/opennebula-csi", "docker.io/nudevco/opennebula-csi")
            and re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest)
            and assets["image.txt"] == f"ghcr.io/sparkaiur/opennebula-csi@{image_digest}\n".encode(),
            "published candidate image differs")
    checksums = [f"{hashlib.sha256(data).hexdigest()}  _candidate/{name}" for name, data in assets.items()]
    require(sorted(candidate_asset(release.tag, "SHA256SUMS").decode().splitlines()) == sorted(checksums),
            "published candidate checksums differ")
    return digest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--source-commit", required=True)
    parser.add_argument("--candidate-ref")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--stable", action="store_true")
    mode.add_argument("--allow-published-rc1", action="store_true")
    args = parser.parse_args(argv)
    try:
        evidence = strict_json_loads(args.evidence.read_bytes())
        head = git_output("rev-parse", "--verify", "HEAD").decode().strip()
        require(head == args.source_commit, "workflow SHA differs from the checked-out source")
        published_rc1 = args.allow_published_rc1 and evidence["chartVersion"] == RC1_VERSION
        commit = resolve_published_rc1(evidence) if published_rc1 else head
        tree = git_output("rev-parse", "--verify", f"{commit}^{{tree}}").decode().strip()
        require(
            evidence["sourceCommit"] == commit and evidence["sourceTree"] == tree,
            "qualified candidate differs from the verified source",
        )
        metadata = git_output("show", f"{tree}:helm/opennebula-csi/Chart.yaml")
        version = require_chart_identity(yaml.safe_load(metadata), evidence["chartVersion"])
        if args.stable:
            require(
                version != RC1_VERSION,
                "stable publication is on hold for the OpenNebula 7.4.2 RC1 candidate",
            )
        if published_rc1:
            verify_published_rc1_assets()
        elif args.candidate_ref or args.stable:
            verify_candidate_assets(evidence, args.candidate_ref)
    except EvidenceError as exc:
        parser.exit(1, f"{exc}\n")
    except (OSError, subprocess.SubprocessError, yaml.YAMLError, KeyError, TypeError, ValueError, RecursionError):
        parser.exit(1, "could not verify committed chart identity\n")


if __name__ == "__main__":
    main()
