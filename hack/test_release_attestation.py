"""Exercise compact validation, authenticated review binding, and promotion continuation."""

import contextlib
import copy
import io
import unittest
import zipfile
from unittest.mock import patch

import check_committed_chart as chart
import release_attestation as att
import publish_rc1 as promotion
from evidence_input import EvidenceError, canonical_json, strict_json_loads
import test_qualification_projection as fixtures


class CompactReleaseTest(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.ProjectionTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.realistic_dispatch_fixture(3, snapshotter=False)
        cb = strict_json_loads((fixture.restricted / "candidate.json").read_bytes())
        rb = strict_json_loads((fixture.restricted / "native.json").read_bytes())
        cb.update(sourceCommit=att.ue.RC1_SOURCE_COMMIT, sourceTree=att.RC1_TREE,
                  chartArchiveSHA256=att.ue.RC1_ARCHIVE_SHA256)
        rb.update(sourceCommit=cb["sourceCommit"], sourceTree=cb["sourceTree"])
        image = cb["images"]["opennebula-csi"]
        for row in rb["clusters"].values():
            bundle = row["readback"]
            bundle["chartSource"] = {}
            bundle["captureCompletedAt"] = bundle["capturedAt"]
            inv = bundle["inventory"]
            uid = inv["metadata"]["uid"]
            replicasets = bundle["replicaSets"]["items"]
            for rs in replicasets:
                if any(owner["uid"] == uid for owner in rs["metadata"]["ownerReferences"]):
                    rs["spec"] = {"template": copy.deepcopy(inv["spec"]["template"])}
            if not any("spec" in rs for rs in replicasets):
                replicasets.append({"metadata": {"uid": "current-rs", "ownerReferences": [
                    {"uid": uid, "controller": True}
                ]}, "spec": {"template": copy.deepcopy(inv["spec"]["template"])}})
                for pod in bundle["controlPods"]["items"]:
                    for owner in pod["metadata"]["ownerReferences"]:
                        if owner["uid"] == uid:
                            owner["uid"] = "current-rs"
        fixture.write_restricted(cb, rb)
        self.fixture = fixture
        self.candidate = cb
        self.receipt = rb
        # The baseline fixture uses synthetic Flux objects. Exercise the real
        # receipt, owner, timestamp, sizing, and alias validators.
        for name, value in (("RC1_IMAGE_REFS", (image,)),
                            ("RC1_PLATFORM_DIGESTS", set(cb["resolvedImageDigests"][image]))):
            override = patch.object(att, name, value)
            override.start()
            self.addCleanup(override.stop)
        for name in ("require_rollout_helm_release", "require_rc1_chart_source", "require_rc1_rollout_scope"):
            override = patch.object(att.ue, name)
            override.start()
            self.addCleanup(override.stop)

    def build(self):
        self.fixture.write_restricted(self.candidate, self.receipt)
        return att.build((self.fixture.restricted / "native.json").read_bytes(), self.candidate, att.BRANCH)

    def test_compact_only_for_oversized_complete_evidence(self):
        data = self.build()
        self.assertEqual(data, self.build())
        doc = att.load(data)
        self.assertGreater(doc["inlinePayloadCharacters"], 65535)
        self.assertLessEqual(len(data), 16 * 1024)
        self.assertNotIn(b"DUMMY-SECRET", data)
        self.assertEqual(doc["provenance"]["restrictedEvidenceSHA256"],
                         att.sha((self.fixture.restricted / "native.json").read_bytes()))
        path = self.fixture.root / "event.json"
        path.write_text(canonical_json({"inputs": {"attestation_json": data.decode()}}))
        files, candidate, digest = att.read_dispatch(path)
        self.assertEqual(files, {att.FILE: data})
        self.assertEqual(candidate["sourceCommit"], att.ue.RC1_SOURCE_COMMIT)
        self.assertEqual(digest, att.sha(data))
        path.write_text(canonical_json({"inputs": {"attestation_json": data.decode(), "candidate_json": "{}"}}))
        with self.assertRaisesRegex(EvidenceError, "exactly one"):
            att.read_dispatch(path)
        with self.assertRaisesRegex(EvidenceError, "oversized inline payload"):
            att.load(canonical_json(dict(doc, inlinePayloadCharacters=65535)).encode())

    def test_missing_gate_late_readback_and_old_inventory_owner_are_rejected(self):
        row = self.receipt["clusters"]["hpldb"]
        gate = row["tests"]["createDelete"]
        gate["result"] = "failed"
        with self.assertRaisesRegex(EvidenceError, "createDelete"):
            self.build()
        gate["result"] = "passed"
        bundle = row["readback"]
        bundle["captureCompletedAt"] = "2999-01-01T00:00:00Z"
        with self.assertRaisesRegex(EvidenceError, "completion"):
            self.build()
        bundle["captureCompletedAt"] = bundle["capturedAt"]
        current = next(rs for rs in bundle["replicaSets"]["items"] if "spec" in rs)
        old = copy.deepcopy(current)
        old["metadata"]["uid"] = "old-rs"
        old["spec"]["template"]["metadata"] = {"labels": {"old": "true"}}
        bundle["replicaSets"]["items"].append(old)
        for pod in bundle["controlPods"]["items"]:
            for owner in pod["metadata"]["ownerReferences"]:
                if owner["uid"] == current["metadata"]["uid"]:
                    owner["uid"] = "old-rs"
        with self.assertRaisesRegex(EvidenceError, "old ReplicaSet"):
            self.build()

    def test_wrong_hash_or_self_approval_fails(self):
        digest = att.sha(self.build())
        run = {"id": 20, "actor": {"id": 30}, "triggering_actor": {"id": 30}}
        review = {"state": "approved", "environments": [{"id": 1}],
                  "comment": f"attempt=1 qualification-attestation-sha256={digest}",
                  "user": {"id": 31, "type": "User"}}
        with patch.object(att, "api_json", return_value=[review]):
            att.require_review(run, 1, digest)
            with self.assertRaisesRegex(EvidenceError, "does not bind"):
                att.require_review(run, 1, "1" * 64)
            review["user"]["id"] = 30
            with self.assertRaisesRegex(EvidenceError, "not independent"):
                att.require_review(run, 1, digest)

    def test_repeated_or_different_workflow_attempt_is_refused(self):
        run = {"id": 20, "head_sha": "a" * 40, "run_attempt": 1, "head_branch": att.BRANCH,
               "event": "workflow_dispatch", "path": ".github/workflows/native-qualification.yaml",
               "repository": {"full_name": att.REPO}, "head_repository": {"full_name": att.REPO},
               "status": "completed", "conclusion": "success"}
        with patch.dict("os.environ", GITHUB_SHA=run["head_sha"]):
            with patch.object(att, "api_json", side_effect=[run, dict(run)]):
                self.assertEqual(att.require_run(20, successful=True), run)
            with patch.object(att, "api_json", side_effect=[dict(run, run_attempt=2), run]):
                with self.assertRaisesRegex(EvidenceError, "fresh first-attempt"):
                    att.require_run(20, successful=True)
            with patch.object(att, "api_json", side_effect=[run, dict(run, head_sha="b" * 40)]):
                with self.assertRaisesRegex(EvidenceError, "protected workflow"):
                    att.require_run(20, successful=True)

    def test_artifact_digest_and_exact_zip_members(self):
        data = self.build()
        def archive(entries):
            zip_bytes = io.BytesIO()
            with zipfile.ZipFile(zip_bytes, "w") as output:
                for name, value in entries:
                    output.writestr(name, value)
            return zip_bytes.getvalue()
        run = {"id": 20, "head_sha": "a" * 40, "repository": {"id": 33}}
        def verify(blob):
            digest = "sha256:" + att.sha(blob)
            metadata = {"id": 44, "name": att.ARTIFACT, "expired": False, "size_in_bytes": len(blob),
                        "digest": digest, "workflow_run": {"id": 20, "head_repository_id": 33,
                        "repository_id": 33, "head_sha": run["head_sha"], "head_branch": att.BRANCH}}
            with patch.object(att, "api_json", return_value=metadata), patch.object(att, "api", return_value=blob):
                return att.read_artifact(run, 44, digest)
        self.assertEqual(verify(archive([(att.FILE, data)])), {att.FILE: data})
        with self.assertRaisesRegex(EvidenceError, "unexpected qualification artifact files"):
            verify(archive([(att.FILE, data), ("private-receipt.json", b"ignored")]))


class PublicationContinuationTest(unittest.TestCase):
    def test_existing_matching_tag_and_explicit_absence_are_distinct_from_errors(self):
        image = promotion.RC1_IMAGE_REFS[0]
        for status, digest, expected in ((200, promotion.RC1_IMAGE_DIGEST, 200), (404, None, 404)):
            with patch.object(promotion, "manifest_response", return_value=(status, {"Docker-Content-Digest": digest})):
                self.assertEqual(promotion.registry_state(image, "ghcr.io"), expected)
        for status, digest in ((200, "sha256:" + "f" * 64), (503, None)):
            with patch.object(promotion, "manifest_response", return_value=(status, {"Docker-Content-Digest": digest})):
                with self.assertRaisesRegex(EvidenceError, "conflicts or cannot be verified"):
                    promotion.registry_state(image, "ghcr.io")

    def test_matching_publication_is_verified_without_rewriting(self):
        draft = {"id": 1, "draft": False}
        with (
            patch.object(promotion.att, "require_environment"),
            patch.object(promotion, "stable_tag", return_value=True),
            patch.object(promotion, "releases", return_value=draft),
            patch.object(promotion, "release_assets", return_value=set()),
            patch.object(promotion, "registry_state", return_value=200),
            patch.object(promotion, "update_pages") as pages,
            patch.object(promotion, "require_served_pages") as served,
            patch.object(promotion, "command", return_value=canonical_json(
                {"digest": promotion.RC1_IMAGE_DIGEST}).encode()) as command,
            patch("pathlib.Path.read_bytes", return_value=b"stable output"),
            patch("pathlib.Path.write_text") as readback,
        ):
            from pathlib import Path

            promotion.publish(Path("fixture"), promotion.att.ue.RC1_SOURCE_COMMIT)
        self.assertEqual(command.call_count, 3)
        self.assertTrue(all(call.args[3] == "inspect" for call in command.call_args_list[:2]))
        command.assert_called_with("gh", "api", "--method", "POST", f"repos/{att.REPO}/pages/builds")
        self.assertEqual([call.kwargs["write"] for call in pages.call_args_list], [False, True])
        served.assert_called_once()
        readback.assert_called_once()


class CandidateTagQualificationTest(unittest.TestCase):
    tag = "v0.6.0-rc.6.one.7.4.2"
    ref = "refs/tags/" + tag

    def test_candidate_compact_dispatch_and_summary(self):
        fixture = fixtures.ProjectionTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        fixture.realistic_dispatch_fixture(3, snapshotter=False)
        cb = strict_json_loads((fixture.restricted / "candidate.json").read_bytes())
        rb = strict_json_loads((fixture.restricted / "native.json").read_bytes())
        cb.update(chartVersion=self.tag[1:], sourceCommit="b" * 40, sourceTree="c" * 40,
                  chartArchiveSHA256="d" * 64)
        rb.update(sourceCommit=cb["sourceCommit"], sourceTree=cb["sourceTree"], providerVersion="7.4.2-1")
        for row in rb["clusters"].values():
            bundle = row["readback"]
            bundle.pop("captureCompletedAt", None)
            bundle["helmRelease"]["status"]["lastAttemptedRevision"] = cb["chartVersion"]
        fixture.write_restricted(cb, rb)
        data = att.build((fixture.restricted / "native.json").read_bytes(), cb, self.tag)
        path = fixture.root / "dispatch.json"
        path.write_text(canonical_json({"inputs": {"attestation_json": data.decode()}}))
        files, candidate, digest = att.read_dispatch(path, target_ref=self.ref)
        self.assertEqual(files, {att.FILE: data})
        self.assertEqual(candidate["sourceTree"], cb["sourceTree"])
        summary = att.promotion_summary(files, 99, self.ref)
        self.assertEqual(summary["evidenceSHA256"], digest)
        self.assertEqual(summary["chartArchiveSHA256"], cb["chartArchiveSHA256"])
        self.assertEqual(summary["providerVersion"], "7.4.2-1")
        self.assertNotIn("captureCompletedAt", summary["clusters"]["hpldb"])
        promotion_root = fixture.root / "promotion"
        promotion_root.mkdir()
        with contextlib.chdir(promotion_root), patch.dict("os.environ", GITHUB_REF=self.ref,
                GITHUB_RUN_ID="101", RUN_ID="99", GITHUB_SHA=cb["sourceCommit"], GITHUB_RUN_ATTEMPT="1",
                GITHUB_REPOSITORY=att.REPO, STABLE_TAG="v0.6.0"):
            folder = promotion_root / "qualification"
            folder.mkdir()
            (folder / att.FILE).write_bytes(data)
            att.summarize_download()
            run = {"id": 99, "head_sha": cb["sourceCommit"], "head_branch": self.tag, "run_attempt": 1,
                   "actor": {"id": 1}, "triggering_actor": {"id": 1}, "event": "workflow_dispatch"}
            artifacts = {"total_count": 1, "artifacts": [{"id": 7, "digest": "sha256:" + "f" * 64}]}
            review = [{"state": "approved", "environments": [{"id": 3}], "user": {"type": "User", "id": 2},
                       "comment": f"attempt=1 qualification-attestation-sha256={digest}"}]
            with (patch.object(att, "require_run", return_value=run),
                  patch.object(att, "api_json", side_effect=[artifacts, review, dict(run, id=101), review]),
                  patch.object(att, "read_artifact", return_value=files),
                  patch.object(att, "require_environment", return_value=3)):
                att.verify_promotion()
            bound = strict_json_loads((promotion_root / "qualification-summary.json").read_bytes())
            self.assertEqual(bound["qualificationArtifactId"], 7)
            self.assertEqual(bound["qualificationRunAttempt"], 1)
        doc = strict_json_loads(data)
        for changed in (dict(doc, dispatchRef=att.BRANCH), dict(doc, providerVersion="7.4.3-1"),
                        dict(doc, inlinePayloadCharacters=65535), dict(doc, provenance={}),
                        dict(doc, candidate=dict(candidate, chartArchiveSHA256="bad")),
                        dict(doc, candidate=dict(candidate, images={})), dict(doc, clusters={})):
            with self.assertRaises(EvidenceError):
                att.load(canonical_json(changed).encode(), target_ref=self.ref)
        for invalid in (data + b" ", data + b" " * 16384):
            with self.assertRaises(EvidenceError):
                att.load(invalid, target_ref=self.ref)
        with self.assertRaises(EvidenceError):
            att.read_dispatch(path)

    def test_qualification_policy_coexistence_and_exact_tag_run(self):
        config = {"id": 1, "can_admins_bypass": False,
                  "deployment_branch_policy": {"custom_branch_policies": True},
                  "protection_rules": [{"type": "required_reviewers", "prevent_self_review": True,
                                        "reviewers": [{"id": 1}]}]}
        branch = {"name": att.BRANCH, "type": "branch"}
        tag = {"name": "v0.6.0-rc.*.one.7.4.*", "type": "tag"}
        for ref in (self.ref, att.REF):
            with patch.object(att, "api_json", side_effect=[config, {"branch_policies": [branch, tag]}]):
                self.assertEqual(att.require_environment(att.QUALIFY_ENV, ref), 1)
        for ref, policies in ((att.REF, [branch, branch, tag]), (self.ref, [branch])):
            with patch.object(att, "api_json", side_effect=[config, {"branch_policies": policies}]):
                with self.assertRaises(EvidenceError):
                    att.require_environment(att.QUALIFY_ENV, ref)
        run = {"id": 1, "run_attempt": 1, "head_branch": self.tag, "head_sha": "b" * 40,
               "event": "workflow_dispatch", "path": ".github/workflows/native-qualification.yaml",
               "repository": {"full_name": att.REPO}, "head_repository": {"full_name": att.REPO},
               "status": "completed", "conclusion": "success"}
        with patch.dict("os.environ", GITHUB_SHA=run["head_sha"]):
            for changed in (dict(run, head_branch=None), dict(run, head_branch=att.BRANCH),
                            dict(run, run_attempt=2), dict(run, path=run["path"] + "@main")):
                with patch.object(att, "api_json", side_effect=[run, changed]), self.assertRaises(EvidenceError):
                    att.require_run(1, successful=True, ref=self.ref)

    def test_published_candidate_assets(self):
        pin = "ghcr.io/sparkaiur/opennebula-csi@sha256:" + "7" * 64
        evidence = {"sourceCommit": "b" * 40, "sourceTree": "c" * 40, "chartVersion": self.tag[1:],
                    "chartArchiveSHA256": att.sha(b"archive"), "images": {"opennebula-csi": pin}}
        assets = {"image.txt": (pin + "\n").encode(), "source-commit.txt": b"b" * 40 + b"\n",
                  "source-tree.txt": b"c" * 40 + b"\n", f"opennebula-csi-{self.tag[1:]}.tgz": b"archive"}
        assets["SHA256SUMS"] = "".join(f"{att.sha(data)}  _candidate/{name}\n"
                                        for name, data in assets.items()).encode()
        with (patch.object(chart, "git_output", return_value=b"b" * 40),
              patch.object(chart, "candidate_asset", side_effect=lambda tag, name: assets[name])):
            chart.verify_candidate_assets(evidence, self.ref)
            with self.assertRaisesRegex(EvidenceError, "archive"):
                chart.verify_candidate_assets(dict(evidence, chartArchiveSHA256="0" * 64), self.ref)
            archive = f"opennebula-csi-{self.tag[1:]}.tgz"
            with patch.dict(assets, {archive: b"replacement"}):
                assets["SHA256SUMS"] = "".join(
                    f"{att.sha(data)}  _candidate/{name}\n"
                    for name, data in assets.items() if name != "SHA256SUMS"
                ).encode()
                for candidate in (evidence, {k: v for k, v in evidence.items() if k != "chartArchiveSHA256"}):
                    with self.assertRaisesRegex(EvidenceError, "archive"):
                        chart.verify_candidate_assets(candidate, self.ref)
            assets["image.txt"] = b"wrong"
            with self.assertRaisesRegex(EvidenceError, "image"):
                chart.verify_candidate_assets(evidence, self.ref)

    def test_candidate_tag_dispatch_records_742_revision_qualification(self):
        fixture = fixtures.ProjectionTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        tag = "v0.6.0-rc.6.one.7.4.2"
        commit = "b" * 40
        tree = "c" * 40
        cb = strict_json_loads((fixture.restricted / "candidate.json").read_bytes())
        rb = strict_json_loads((fixture.restricted / "native.json").read_bytes())
        cb.update(chartVersion=tag.removeprefix("v"), sourceCommit=commit, sourceTree=tree)
        rb.update(sourceCommit=commit, sourceTree=tree, providerVersion="7.4.2-1")
        for row in rb["clusters"].values():
            row["readback"]["helmRelease"]["status"]["lastAttemptedRevision"] = cb["chartVersion"]
        fixture.write_restricted(cb, rb)
        pc, pr = att.qp.project((fixture.restricted / "native.json").read_bytes(), cb)
        cb_bytes = canonical_json(pc).encode()
        pr_bytes = canonical_json(pr).encode()
        event_path = fixture.root / "dispatch.json"
        event_path.write_text(canonical_json({
            "inputs": {
                "candidate_json": cb_bytes.decode(),
                "qualification_json": pr_bytes.decode(),
                "restricted_evidence_sha256": pr["restrictedEvidenceSHA256"],
                "projection_sha256": att.sha(pr_bytes),
            }
        }))
        out = fixture.root / "recorded-qualification"
        run = {
            "id": 99, "head_sha": commit, "run_attempt": 1, "head_branch": tag,
            "event": "workflow_dispatch", "path": ".github/workflows/native-qualification.yaml",
            "repository": {"full_name": att.REPO}, "head_repository": {"full_name": att.REPO},
            "status": "in_progress", "conclusion": None,
            "actor": {"id": 30}, "triggering_actor": {"id": 30},
        }
        env_cfg = {
            "id": 7,
            "can_admins_bypass": False,
            "protection_rules": [{"type": "required_reviewers", "reviewers": [{"id": 31}], "prevent_self_review": True}],
            "deployment_branch_policy": {"custom_branch_policies": True},
        }
        policies = {"branch_policies": [{"type": "tag", "name": "v0.6.0-rc.*.one.7.4.*"}]}
        approvals = [{"state": "approved", "environments": [{"id": 7}], "user": {"id": 31, "type": "User"}}]
        with (
            patch.dict("os.environ", {
                "GITHUB_REF": f"refs/tags/{tag}",
                "GITHUB_RUN_ATTEMPT": "1",
                "GITHUB_SHA": commit,
                "GITHUB_RUN_ID": "99",
                "GITHUB_EVENT_PATH": str(event_path),
            }),
            patch.object(att, "api_json", side_effect=[run, dict(run), env_cfg, policies, approvals]),
        ):
            att.review_current_dispatch(out, preflight=False)
        self.assertEqual((out / "candidate.json").read_bytes(), cb_bytes)
        self.assertEqual((out / "native-projection.json").read_bytes(), pr_bytes)
        summary = att.promotion_summary({name: (out / name).read_bytes() for name in att.INLINE_FILES},
                                        run["id"], self.ref)
        self.assertEqual(summary["chartArchiveSHA256"], cb["chartArchiveSHA256"])
        self.assertEqual(strict_json_loads((fixture.root / "qualified-candidate.json").read_bytes())["chartVersion"], tag.removeprefix("v"))


if __name__ == "__main__":
    unittest.main()
