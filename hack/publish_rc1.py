"""Verify and publish the exact approved RC1 as v0.6.0."""

import argparse
import gzip
import io
import json
import os
import subprocess
import tarfile
import tempfile
import time
from pathlib import Path

import yaml

import qualification_projection as qp
import release_attestation as att
from check_committed_chart import RC1_IMAGE_DIGEST, RC1_IMAGE_REFS, resolve_published_rc1, verify_published_rc1_assets
from evidence_input import EvidenceError, canonical_json, require, strict_json_loads
from guard_candidate_publication import fetch, manifest_response
from promote_chart import build_chart
from verify_registry_digest import manifest_digest

TAG = "v0.6.0"
CHART = "opennebula-csi-0.6.0.tgz"
SUMMARY = "qualification-summary.json"
PUBLICATION = "stable-publication.json"
PAGES = "https://sparkaiur.github.io/storage-provider-opennebula/charts/qualified/"
REGISTRIES = ("ghcr.io", "registry-1.docker.io")


def command(*args, cwd=None):
    return subprocess.check_output(args, cwd=cwd, timeout=120)


def canonicalize_chart(path):
    # Helm includes wall-clock timestamps. Normalize packaging headers so an
    # approved continuation produces the same checksum from the same files.
    output = io.BytesIO()
    with tarfile.open(path, "r:gz") as source, gzip.GzipFile(fileobj=output, mode="wb", mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as archive:
            for item in sorted(source.getmembers(), key=lambda entry: entry.name):
                require(item.isfile() or item.isdir(), "packaged chart has unexpected entries")
                member = tarfile.TarInfo(item.name)
                member.type, member.size, member.mode = item.type, item.size, item.mode
                archive.addfile(member, source.extractfile(item) if item.isfile() else None)
    path.write_bytes(output.getvalue())


def prepare(run_id, artifact_id, digest, output):
    require(os.environ["GITHUB_REF"] == att.REF and os.environ["GITHUB_REPOSITORY"] == att.REPO,
            "promotion requires the protected release branch")
    require(command("git", "rev-parse", "HEAD").decode().strip() == os.environ["GITHUB_SHA"],
            "promotion checkout differs from reviewed workflow")
    run = att.require_run(run_id, successful=True)
    files = att.read_artifact(run, artifact_id, digest)
    if att.FILE in files:
        data = files[att.FILE]
        doc = att.load(data)
        candidate = doc["candidate"]
        att.require_review(run, att.require_environment(att.QUALIFY_ENV), att.sha(data))
        summary = {
            "kind": "OpenNebulaNativeQualificationSummary/v2",
            "sourceCommit": candidate["sourceCommit"], "sourceTree": candidate["sourceTree"],
            "chartVersion": candidate["chartVersion"], "images": candidate["images"],
            "providerVersion": doc["providerVersion"], "evidenceKind": att.KIND,
            "evidenceSHA256": att.sha(data), "attestation": doc,
        }
    else:
        cb, pb = (files[name] for name in att.INLINE_FILES)
        _, candidate = qp.load_public(pb, cb)
        att.require_review(run, att.require_environment(att.QUALIFY_ENV))
        summary = qp.summary(pb, cb, str(run_id))
    require(candidate["sourceCommit"] == att.ue.RC1_SOURCE_COMMIT, "promotion requires the approved RC1")
    summary.update(qualificationRun=run_id, qualificationRunAttempt=1,
                   qualificationWorkflowCommit=run["head_sha"],
                   qualificationArtifactId=artifact_id, qualificationArtifactDigest=digest)
    commit = resolve_published_rc1(candidate)
    verify_published_rc1_assets()
    build_chart(candidate, TAG[1:], output, verified_source=commit)
    canonicalize_chart(output / CHART)
    (output / SUMMARY).write_text(canonical_json(summary) + "\n")
    return commit


def registry_state(image, registry):
    repo = image.removeprefix("ghcr.io/").split("@", 1)[0]
    code, headers = manifest_response(registry, repo, TAG)
    require(code == 404 or (code == 200 and headers.get("Docker-Content-Digest") == RC1_IMAGE_DIGEST),
            "stable registry tag conflicts or cannot be verified")
    return code


def stable_tag(commit):
    refs = command("git", "ls-remote", "origin", f"refs/tags/{TAG}", f"refs/tags/{TAG}^{{}}").decode()
    matches = [row.split() for row in refs.splitlines()]
    tips = dict((ref, sha) for sha, ref in matches)
    if tips:
        require(tips.get(f"refs/tags/{TAG}^{{}}", tips.get(f"refs/tags/{TAG}")) == commit,
                "stable Git tag targets a different commit")
    return bool(tips)


def releases():
    pages = command("gh", "api", "--paginate", "--slurp", f"repos/{att.REPO}/releases?per_page=100")
    matches = [item for page in strict_json_loads(pages) for item in page if item["tag_name"] == TAG]
    require(len(matches) <= 1, "stable release identity is ambiguous")
    if matches:
        require(matches[0]["prerelease"] is False, "stable release is marked as a prerelease")
    return next(iter(matches), None)


def release_assets(release, output):
    names = {item["name"]: item for item in release["assets"]}
    require(len(names) == len(release["assets"]), "duplicate stable release asset names")
    for name in {CHART, SUMMARY} & names.keys():
        data = command("gh", "api", "-H", "Accept: application/octet-stream",
                       f"repos/{att.REPO}/releases/assets/{names[name]['id']}")
        require(data == (output / name).read_bytes(), "stable release asset conflicts")
    return {CHART, SUMMARY} - names.keys()


def make_or_complete_draft(release, output, commit, missing):
    if release is None:
        command("gh", "release", "create", TAG, "--repo", att.REPO, "--draft", "--target", commit,
                "--title", TAG, "--notes", "Promoted the qualified OpenNebula 7.4.2 RC1 image and chart.",
                str(output / CHART), str(output / SUMMARY))
    elif missing:
        require(release["draft"] is True, "published release is missing required assets")
        command("gh", "release", "upload", TAG, "--repo", att.REPO, *(str(output / name) for name in sorted(missing)))
    updated = releases()
    require(updated is not None and (release is None or release["id"] == updated["id"])
            and not release_assets(updated, output), "stable release draft readback differs")
    return updated


def pages_entry(index, expected):
    rows = [row for row in index["entries"].get("opennebula-csi", []) if row["version"] == TAG[1:]]
    if rows:
        require(len(rows) == 1 and rows[0]["digest"] == expected and rows[0]["urls"] == [PAGES + CHART],
                "qualified Pages index conflicts")
    return bool(rows)


def update_pages(archive, *, write):
    data = archive.read_bytes()
    for _ in range(3):
        command("git", "fetch", "--no-tags", "origin", "refs/heads/gh-pages")
        with tempfile.TemporaryDirectory() as directory:
            worktree = Path(directory) / "pages"
            command("git", "worktree", "add", "--detach", str(worktree), "FETCH_HEAD")
            try:
                channel = worktree / "charts/qualified"
                index, target = channel / "index.yaml", channel / CHART
                if target.exists():
                    require(target.is_file() and not target.is_symlink() and target.read_bytes() == data,
                            "qualified Pages chart conflicts")
                if index.exists():
                    require(not index.is_symlink(), "qualified Pages index is a link")
                    current = yaml.safe_load(index.read_bytes())
                    if pages_entry(current, att.sha(data)):
                        require(target.is_file(), "qualified Pages index lacks its chart archive")
                        return
                if not write:
                    return
                channel.mkdir(parents=True, exist_ok=True)
                require(channel.resolve().is_relative_to(worktree), "qualified chart path escapes Pages checkout")
                # Index only the new package and merge the previous entries as-is.
                stage = Path(directory) / "index"
                stage.mkdir()
                (stage / CHART).write_bytes(data)
                args = ["helm", "repo", "index", str(stage), "--url", PAGES.rstrip("/")]
                if index.exists():
                    args.extend(("--merge", str(index)))
                command(*args)
                built_index = (stage / "index.yaml").read_bytes()
                require(pages_entry(yaml.safe_load(built_index), att.sha(data)), "new Pages index differs")
                target.write_bytes(data)
                index.write_bytes(built_index)
                command("git", "add", "--", f"charts/qualified/{CHART}", "charts/qualified/index.yaml", cwd=worktree)
                command("git", "-c", "user.name=github-actions", "-c", "user.email=github-actions@users.noreply.github.com",
                        "commit", "-m", f"Publish qualified stable chart {TAG}", cwd=worktree)
                pushed = subprocess.run(
                    ["git", "-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential",
                     "push", "origin", "HEAD:refs/heads/gh-pages"], cwd=worktree, timeout=120,
                )
                if pushed.returncode == 0:
                    return
            finally:
                command("git", "worktree", "remove", "--force", str(worktree))
    require(False, "qualified Pages branch did not accept a fast-forward update")


def require_served_pages(archive):
    data = archive.read_bytes()
    deadline = time.monotonic() + 240
    while True:
        code, _, body = fetch(PAGES + CHART, {"Cache-Control": "no-cache"})
        require(code == 404 or (code == 200 and body == data), "served stable chart conflicts or is unavailable")
        if code == 200:
            status, _, index = fetch(PAGES + "index.yaml", {"Cache-Control": "no-cache"})
            require(status in (200, 404), "served Pages index is unavailable")
            if status == 200 and pages_entry(yaml.safe_load(index), att.sha(data)):
                return
        require(time.monotonic() < deadline, "served stable chart is not ready")
        time.sleep(10)


def publish(output, commit):
    att.require_environment(att.PROMOTE_ENV)
    tag_exists = stable_tag(commit)
    release = releases()
    missing = release_assets(release, output) if release else {CHART, SUMMARY}
    if release and not release["draft"]:
        require(tag_exists and not missing, "published release identity or assets differ")
    if release and release["draft"]:
        require(release["target_commitish"] == commit, "stable draft target differs")
    states = [registry_state(image, registry) for image, registry in zip(RC1_IMAGE_REFS, REGISTRIES)]
    update_pages(output / CHART, write=False)
    for image, registry, status in zip(RC1_IMAGE_REFS, REGISTRIES, states):
        stable = image.split("@", 1)[0] + ":" + TAG
        if status == 404 and registry_state(image, registry) == 404:
            command("docker", "buildx", "imagetools", "create", "--prefer-index=false", "--tag", stable, image)
        descriptor = command("docker", "buildx", "imagetools", "inspect", stable, "--format", "{{json .Manifest}}")
        manifest_digest(descriptor, RC1_IMAGE_DIGEST)
    release = make_or_complete_draft(release, output, commit, missing)
    update_pages(output / CHART, write=True)
    # Token pushes do not trigger legacy Pages. Retry the build on continuation too.
    command("gh", "api", "--method", "POST", f"repos/{att.REPO}/pages/builds")
    require_served_pages(output / CHART)
    if release["draft"]:
        command("gh", "release", "edit", TAG, "--repo", att.REPO, "--draft=false")
    verified = releases()
    require(verified["id"] == release["id"] and verified["draft"] is False and stable_tag(commit)
            and not release_assets(verified, output), "published stable release readback differs")
    (output / PUBLICATION).write_text(canonical_json({
        "releaseId": verified["id"], "sourceCommit": commit, "chartSHA256": att.sha((output / CHART).read_bytes()),
        "imageDigest": RC1_IMAGE_DIGEST, "qualificationSummarySHA256": att.sha((output / SUMMARY).read_bytes()),
    }) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("prepare", "publish"))
    args = parser.parse_args()
    output = Path("stable-output")
    try:
        if args.command == "prepare":
            prepare(att.positive_id(os.environ["QUALIFICATION_RUN"]), att.positive_id(os.environ["QUALIFICATION_ARTIFACT"]),
                    os.environ["QUALIFICATION_DIGEST"], output)
        else:
            require(os.environ["GITHUB_REF"] == att.REF and os.environ["GITHUB_REPOSITORY"] == att.REPO,
                    "publication requires the protected release branch")
            summary = strict_json_loads((output / SUMMARY).read_bytes())
            require(summary["sourceCommit"] == att.ue.RC1_SOURCE_COMMIT, "publication source is outside approved RC1")
            publish(output, summary["sourceCommit"])
    except EvidenceError as exc:
        parser.exit(1, f"{exc}\n")
    except (KeyError, ValueError, TypeError, OSError, subprocess.SubprocessError, yaml.YAMLError):
        parser.exit(1, "stable promotion or publication readback failed\n")


if __name__ == "__main__":
    main()
