"""The promoted package takes its files and appVersion from the qualified commit."""

import copy
import hashlib
import io
import json
import shutil
import subprocess
import sys
import tarfile
import unittest
from unittest.mock import patch

import yaml

import check_committed_chart as committed
from qualification_projection import project
from test_qualification_projection import HACK, ROOT, RestrictedFixture, compat, git


class CommittedChartPromotionTest(RestrictedFixture, unittest.TestCase):
    def setUp(self):
        compat.ReleaseCompatibilityTest.setUp(self)
        self.checkout = self.root / "checkout"
        self.chart = self.checkout / "helm/opennebula-csi"
        shutil.copytree(ROOT / "helm/opennebula-csi", self.chart)
        (self.checkout / ".gitignore").write_text("helm/opennebula-csi/values-ignored.yaml\n")
        git(self.checkout, "init", "-q")

    def commit_chart(self, **overrides):
        path = self.chart / "Chart.yaml"
        metadata = yaml.safe_load(path.read_text())
        metadata.update(version="0.6.0-rc.1.one.7.4.2", appVersion="v0.6.0-rc.1.one.7.4.2")
        metadata.update(overrides)
        path.write_text(yaml.safe_dump(metadata))
        return self.bind_fixture_commit()

    def bind_fixture_commit(self):
        git(self.checkout, "add", ".gitignore", "helm")
        git(self.checkout, "commit", "-qm", "qualified chart fixture")
        commit = git(self.checkout, "rev-parse", "HEAD")
        tree = git(self.checkout, "rev-parse", "HEAD^{tree}")
        self.build_restricted(commit, tree)
        return tree

    def promote(self, output, candidate, receipt):
        return subprocess.run([
            sys.executable, str(HACK / "promote_chart.py"),
            "--candidate", str(candidate), "--receipt", str(receipt),
            "--version", "0.6.0", "--output", str(output),
        ], cwd=self.checkout, text=True, capture_output=True)

    def test_qualification_binds_a_separate_workflow_commit_to_published_rc1(self):
        original_tree = self.commit_chart()
        original = git(self.checkout, "rev-parse", "HEAD")
        tag = "v0.6.0-rc.1.one.7.4.2"
        git(self.checkout, "tag", "-am", "fixture candidate", tag)
        evidence = dict(self.candidate, images={"opennebula-csi": committed.RC1_IMAGE_REFS[1]})
        self.commit_chart(version="0.6.0-rc.2.one.7.4.2", appVersion="v0.6.0-rc.2.one.7.4.2")
        trusted = git(self.checkout, "rev-parse", "HEAD")
        origin = self.root / "origin.git"
        git(self.checkout, "clone", "--quiet", "--bare", ".", str(origin))
        git(self.checkout, "remote", "add", "origin", str(origin))

        path = self.root / "candidate.json"
        chart_asset = b"published chart archive fixture"
        reads = []

        def verify(candidate, *, mode="--allow-published-rc1", chart=chart_asset, digest=committed.RC1_IMAGE_DIGEST):
            path.write_text(json.dumps(candidate))
            actual_check_output = subprocess.check_output

            def read_command(command, **kwargs):
                if command[0] == "git":
                    return actual_check_output(command, cwd=self.checkout, **kwargs)
                self.assertEqual(command[:4], ["docker", "buildx", "imagetools", "inspect"])
                reads.append(command[4])
                return json.dumps({"digest": digest}).encode()

            with (
                patch.object(committed, "RC1_COMMIT", original),
                patch.object(committed, "RC1_TREE", original_tree),
                patch.object(committed, "RC1_CHART_SHA256", hashlib.sha256(chart_asset).hexdigest()),
                patch.object(committed, "urlopen", return_value=io.BytesIO(chart)),
                patch.object(committed.subprocess, "check_output", side_effect=read_command),
            ):
                committed.main([mode, "--source-commit", trusted, "--evidence", str(path)])

        verify(evidence)
        self.assertCountEqual(reads, committed.RC1_IMAGE_REFS)
        self.assertEqual(git(self.checkout, "rev-parse", "HEAD"), trusted)

        for label, candidate, kwargs, message in (
            ("wrong tree", dict(evidence, sourceTree="0" * 40), {}, "limited to the published"),
            ("wrong index", dict(evidence, images={"opennebula-csi": "other@sha256:" + "0" * 64}), {}, "driver differs"),
            ("wrong platform", dict(evidence, resolvedImageDigests={committed.RC1_IMAGE_REFS[1]: ["sha256:" + "0" * 64]}), {}, "platform differs"),
            ("wrong chart asset", evidence, {"chart": b"substituted chart archive"}, "chart SHA-256 differs"),
            ("wrong registry digest", evidence, {"digest": "sha256:" + "0" * 64}, "could not verify the published RC1 image index"),
            ("stable source remains bound", evidence, {"mode": "--stable"}, "qualified candidate differs from the verified source"),
        ):
            with self.subTest(label=label), patch("sys.stderr", new_callable=io.StringIO) as errors:
                with self.assertRaises(SystemExit) as failure:
                    verify(candidate, **kwargs)
                self.assertEqual(failure.exception.code, 1)
                self.assertIn(message, errors.getvalue())

        git(origin, "update-ref", f"refs/tags/{tag}", trusted)
        with patch("sys.stderr", new_callable=io.StringIO) as errors:
            with self.assertRaises(SystemExit) as failure:
                verify(evidence)
            self.assertEqual(failure.exception.code, 1)
            self.assertIn("published RC1 tag differs from the approved commit", errors.getvalue())

    def test_packages_only_files_from_the_qualified_tree(self):
        tree = self.commit_chart()
        untracked = self.chart / "templates/extra-untracked.yaml"
        untracked.write_text(
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: untracked-config\n"
        )
        ignored = self.chart / "values-ignored.yaml"
        ignored.write_text("image:\n  repository: unreviewed.example/driver\n")
        relative = str(ignored.relative_to(self.checkout))
        self.assertEqual(git(self.checkout, "check-ignore", relative), relative)
        self.assertEqual(git(self.checkout, "status", "--porcelain", "--untracked-files=no"), "")

        previous = self.root / "previous"
        previous.mkdir()
        subprocess.run(
            ["helm", "package", str(self.chart), "--destination", str(previous)],
            check=True, capture_output=True,
        )
        with tarfile.open(previous / "opennebula-csi-0.6.0-rc.1.one.7.4.2.tgz") as archive:
            self.assertTrue({
                "opennebula-csi/templates/extra-untracked.yaml",
                "opennebula-csi/values-ignored.yaml",
            }.issubset(archive.getnames()))

        tracked = git(self.checkout, "ls-tree", "-r", "--name-only", tree, "--", "helm/opennebula-csi")
        expected = {path.removeprefix("helm/") for path in tracked.splitlines()}
        projected = self.root / "projected"
        self.project_files(projected)
        output = self.root / "package"
        result = self.promote(output, projected / "candidate.json", projected / "native-projection.json")
        self.assertEqual(result.returncode, 0, result.stderr)
        with tarfile.open(output / "opennebula-csi-0.6.0.tgz") as archive:
            self.assertCountEqual([m.name for m in archive if m.isfile()], expected)
            metadata = yaml.safe_load(archive.extractfile("opennebula-csi/Chart.yaml"))
            self.assertEqual(metadata["version"], "0.6.0")
            self.assertEqual(metadata["appVersion"], "v0.6.0-rc.1.one.7.4.2")

    def test_refuses_each_committed_chart_identity_mismatch(self):
        output = self.root / "package"
        for override in ({"version": "0.6.0-rc.4"}, {"appVersion": "v0.6.0-rc.4"}):
            with self.subTest(override=override):
                self.commit_chart(**override)
                result = self.promote(
                    output, self.restricted / "candidate.json", self.restricted / "native.json",
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("committed chart metadata differs from the qualified candidate", result.stderr)
                self.assertFalse(output.exists())

    def test_promotion_refuses_rc1_and_rc4_chart_identity_swaps(self):
        rc1, rc4 = "0.6.0-rc.1.one.7.4.2", "0.6.0-rc.4"
        for committed, deployed in ((rc1, rc4), (rc4, rc1)):
            with self.subTest(committed=committed, deployed=deployed):
                values_path = self.chart / "values.yaml"
                values = yaml.safe_load(values_path.read_text())
                values["image"]["tag"] = "v" + committed
                values_path.write_text(yaml.safe_dump(values, sort_keys=False))
                self.commit_chart(version=committed, appVersion="v" + committed)
                self.receipt["providerVersion"] = "7.4.0" if deployed == rc4 else "7.4.2"
                self.candidate["chartVersion"] = deployed
                for cluster in self.receipt["clusters"].values():
                    cluster["readback"]["helmRelease"]["status"]["lastAttemptedRevision"] = deployed
                self.write_restricted(self.candidate, self.receipt)
                projected = self.root / f"projected-{committed}"
                self.project_files(projected)
                output = self.root / "package"
                for candidate_path, receipt_path in (
                    (self.restricted / "candidate.json", self.restricted / "native.json"),
                    (projected / "candidate.json", projected / "native-projection.json"),
                ):
                    with self.subTest(receipt=receipt_path.name):
                        result = self.promote(output, candidate_path, receipt_path)
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("committed chart metadata differs from the qualified candidate", result.stderr)
                        self.assertFalse(output.exists())

    def test_promotion_rejects_a_stable_version_in_the_candidate_slot(self):
        self.commit_chart(version="0.6.0", appVersion="v0.6.0")
        self.candidate["chartVersion"] = "0.6.0"
        for cluster in self.receipt["clusters"].values():
            cluster["readback"]["helmRelease"]["status"]["lastAttemptedRevision"] = "0.6.0"
        self.write_restricted(self.candidate, self.receipt)
        output = self.root / "package"
        result = self.promote(
            output, self.restricted / "candidate.json", self.restricted / "native.json",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("release candidate version", result.stderr)
        self.assertFalse(output.exists())

    def test_promotion_requires_flux_chart_version_to_match_the_candidate(self):
        self.commit_chart()
        readback = self.receipt["clusters"]["bravo"]["readback"]
        readback["helmRelease"]["status"]["lastAttemptedRevision"] = "0.6.0-rc.4"
        self.write_restricted(self.candidate, self.receipt)
        output = self.root / "package"
        result = self.promote(
            output, self.restricted / "candidate.json", self.restricted / "native.json",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Flux chart version differs", result.stderr)
        self.assertFalse(output.exists())

    def test_promotion_respects_the_checkout_committed_chart_identity(self):
        chart_bytes = subprocess.check_output(
            ["git", "-C", str(ROOT), "show", "HEAD:helm/opennebula-csi/Chart.yaml"],
        )
        (self.chart / "Chart.yaml").write_bytes(chart_bytes)
        self.bind_fixture_commit()
        output = self.root / "package"
        result = self.promote(
            output, self.restricted / "candidate.json", self.restricted / "native.json",
        )
        metadata = yaml.safe_load(chart_bytes)
        identity = metadata["version"], metadata["appVersion"]
        if identity == ("0.6.0-rc.1.one.7.4.2", "v0.6.0-rc.1.one.7.4.2"):
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue((output / "opennebula-csi-0.6.0.tgz").is_file())
        else:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("committed chart metadata differs from the qualified candidate", result.stderr)
            self.assertFalse(output.exists())

    def test_restricted_entrypoints_reject_invalid_attestations_before_writing(self):
        self.commit_chart()
        approval_error = "trusted operator approval is missing or invalid\n"
        gate = ("clusters", "hpldb", "tests", "createDelete")
        gate_error = "missing or invalid captured native test evidence: createDelete\n"
        inputs = (
            (("approval", "operator"), True, approval_error),
            (("approval", "operator"), "", approval_error),
            (("approval", "changeReference"), True, approval_error),
            (("approval", "changeReference"), "", approval_error),
            ((*gate, "commands"), [], gate_error),
            ((*gate, "commands"), [""], gate_error),
            ((*gate, "commands"), [True], gate_error),
            ((*gate, "commands"), "DUMMY-SECRET-command", gate_error),
            ((*gate, "backendReceiptsSHA256"), "a" * 63, gate_error),
            ((*gate, "backendReceiptsSHA256"), "DUMMY-SECRET-short", gate_error),
            ((*gate, "backendReceiptsSHA256"), "A" * 64, gate_error),
            ((*gate, "artifactURI"), True, gate_error),
            ((*gate, "artifactURI"), "", gate_error),
            ((*gate, "artifactURI"), "awaiting upload", gate_error),
            ((*gate, "artifactURI"), "pending", gate_error),
            ((*gate, "artifactURI"), " s3://DUMMY-SECRET-artifact ", gate_error),
            ((*gate, "artifactURI"), "s3://DUMMY-SECRET-artifact/receipts/run%ZZ", gate_error),
            ((*gate, "artifactURI"), "https://DUMMY-SECRET-artifact.example.invalid:abc/receipts/42", gate_error),
        )
        candidate_path = self.restricted / "candidate.json"
        receipt_path = self.restricted / "native.json"
        candidate_output, receipt_output = self.root / "candidate.json", self.root / "projection.json"
        package_output = self.root / "package"
        for path, value, message in inputs:
            with self.subTest(path=path, value=value):
                receipt = copy.deepcopy(self.receipt)
                target = receipt
                for key in path[:-1]:
                    target = target[key]
                target[path[-1]] = value
                self.write_restricted(self.candidate, receipt)
                for entrypoint, result in (
                    ("qualify", self.cli(
                        "qualify", "--stable", "--candidate", str(candidate_path), "--evidence", str(receipt_path),
                    )),
                    ("project", self.project_command(candidate_output, receipt_output)),
                    ("promote_chart", self.promote(package_output, candidate_path, receipt_path)),
                ):
                    with self.subTest(entrypoint=entrypoint):
                        self.assertEqual((result.returncode, result.stderr), (1, message))
                        self.assertEqual(result.stdout, "")
                for output in (candidate_output, receipt_output, package_output):
                    self.assertFalse(output.exists())

    def test_restricted_quarantine_inventory_preserves_json_types(self):
        self.commit_chart()
        self.candidate["quarantineExceptions"]["hpldb"] = [{"imageID": 1, "volume": "fixture"}]
        readback = self.receipt["clusters"]["hpldb"]["readback"]
        candidate_path = self.restricted / "candidate.json"
        receipt_path = self.restricted / "native.json"
        projected_candidate = self.root / "candidate.json"
        projected_receipt = self.root / "projection.json"
        package_output = self.root / "package"
        candidate_args = ("--candidate", str(candidate_path))
        receipt_args = ("--evidence", str(receipt_path))

        for image_id in (True, 1.0):
            with self.subTest(image_id=image_id):
                readback["quarantineExceptions"] = [{"volume": "fixture", "imageID": image_id}]
                self.write_restricted(self.candidate, self.receipt)
                rollout = self.check_ordinary_readback(self.candidate, readback)
                self.assertEqual(rollout.returncode, 0, rollout.stderr)
                self.assertIs(json.loads(rollout.stdout)["ready"], True)

                for command, result in (
                    ("qualify", self.cli("qualify", *candidate_args, *receipt_args)),
                    ("qualify --stable", self.cli("qualify", "--stable", *candidate_args, *receipt_args)),
                    ("project", self.project_command(projected_candidate, projected_receipt)),
                    ("promote_chart", self.promote(package_output, candidate_path, receipt_path)),
                ):
                    with self.subTest(command=command):
                        self.assertEqual(
                            (result.returncode, result.stdout, result.stderr),
                            (1, "", "quarantine exception inventory changed\n"),
                        )
                for output in (projected_candidate, projected_receipt, package_output):
                    self.assertFalse(output.exists())

        readback["quarantineExceptions"] = [{"volume": "fixture", "imageID": 1}]
        self.write_restricted(self.candidate, self.receipt)
        result = self.cli("qualify", "--stable", *candidate_args, *receipt_args)
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
        result = self.project_command(projected_candidate, projected_receipt)
        self.assertEqual(result.returncode, 0, result.stderr)
        candidate = json.loads(projected_candidate.read_bytes())
        receipt = json.loads(projected_receipt.read_bytes())
        self.assertEqual(
            candidate["quarantineExceptions"]["hpldb"],
            receipt["clusters"]["hpldb"]["readback"]["quarantineExceptions"],
        )

    def test_stable_entrypoints_reject_reused_cluster_identity(self):
        self.commit_chart()
        candidate, receipt = project(self.receipt_bytes, self.candidate)
        uid = self.candidate["clusterUIDs"]["hplsvc"]
        self.candidate["clusterUIDs"]["bravo"] = uid
        self.receipt["clusters"]["bravo"]["readback"]["clusterUID"] = uid
        self.write_restricted(self.candidate, self.receipt)
        candidate_path = self.restricted / "candidate.json"
        receipt_path = self.restricted / "native.json"
        projection_candidate = self.root / "candidate.json"
        projection_receipt = self.root / "native-projection.json"
        package = self.root / "package"
        flags = ("--candidate", str(candidate_path), "--evidence", str(receipt_path))
        error = "stable qualification requires distinct, non-empty cluster UIDs\n"

        result = self.cli("qualify", *flags)
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
        for result in (
            self.cli("qualify", "--stable", *flags),
            self.project_command(projection_candidate, projection_receipt),
            self.promote(package, candidate_path, receipt_path),
        ):
            self.assertEqual((result.returncode, result.stdout, result.stderr), (1, "", error))
        for output in (projection_candidate, projection_receipt, package):
            self.assertFalse(output.exists())

        compat.reuse_projected_cluster_uid(candidate, receipt)
        compat.bind_projection(candidate, receipt, self.candidate, self.receipt_bytes)
        projection_candidate.write_text(json.dumps(candidate))
        projection_receipt.write_text(json.dumps(receipt))
        approval = self.root / "reviewed-hashes.json"
        approval.write_text(json.dumps({
            "restricted_evidence_sha256": compat.raw_sha256(self.receipt_bytes),
            "projection_sha256": compat.raw_sha256(projection_receipt.read_bytes()),
        }))
        for result in (
            self.cli(
                "qualify", "--public", "--approval-file", str(approval),
                "--candidate", str(projection_candidate), "--evidence", str(projection_receipt),
            ),
            self.promote(package, projection_candidate, projection_receipt),
        ):
            self.assertEqual((result.returncode, result.stdout, result.stderr), (1, "", error))
        self.assertFalse(package.exists())

        self.candidate["clusterUIDs"]["bravo"] = " "
        self.receipt["clusters"]["bravo"]["readback"]["clusterUID"] = " "
        self.write_restricted(self.candidate, self.receipt)
        result = self.cli("qualify", "--stable", *flags)
        self.assertEqual((result.returncode, result.stdout, result.stderr), (1, "", error))

    def test_promoted_chart_must_reproduce_the_qualified_inventory_pin(self):
        self.commit_chart()
        baseline = project(self.receipt_bytes, self.candidate)
        driver_pin = self.candidate["images"]["opennebula-csi"]
        driver_digest = driver_pin.split("@", 1)[1]
        pin_error = "inventory controller must share the exact CSI driver image reference"
        for name, inventory_pin in (
            ("identical", driver_pin),
            ("mirror", "registry.example/inventory@" + driver_digest),
            ("different", driver_pin.split("@", 1)[0] + "@sha256:" + "f" * 64),
        ):
            with self.subTest(inventory=name):
                self.candidate["images"]["inventory-controller"] = inventory_pin
                self.receipt["images"]["inventory-controller"] = inventory_pin
                for cluster in self.receipt["clusters"].values():
                    bundle = cluster["readback"]
                    inventory = bundle["controlPods"]["items"][1]
                    compat.set_pod_images(inventory, self.candidate["images"], ("inventory-controller",))
                    bundle["inventory"]["spec"]["template"]["spec"]["containers"] = [
                        container.copy() for container in inventory["spec"]["containers"]
                    ]
                self.write_restricted(self.candidate, self.receipt)
                projected = self.root / name
                qualification = self.cli(
                    "qualify", "--stable", "--candidate", str(self.restricted / "candidate.json"),
                    "--evidence", str(self.restricted / "native.json"),
                )
                if name == "identical":
                    self.assertEqual((qualification.returncode, qualification.stdout), (0, "true\n"), qualification.stderr)
                    self.project_files(projected)
                else:
                    self.assertEqual((qualification.returncode, qualification.stdout), (1, ""))
                    self.assertIn(pin_error, qualification.stderr)
                    projection = self.project_command(projected / "candidate.json", projected / "native-projection.json")
                    self.assertEqual((projection.returncode, projection.stdout), (1, ""))
                    self.assertIn(pin_error, projection.stderr)
                    self.assertFalse(projected.exists())
                    candidate, receipt = copy.deepcopy(baseline)
                    candidate["images"]["inventory-controller"] = inventory_pin
                    receipt["images"]["inventory-controller"] = inventory_pin
                    for cluster in receipt["clusters"].values():
                        bundle = cluster["readback"]
                        pod = bundle["controlPods"]["items"][1]
                        compat.set_pod_images(pod, candidate["images"], ("inventory-controller",))
                        bundle["inventory"]["spec"]["template"]["spec"]["containers"] = copy.deepcopy(
                            pod["spec"]["containers"]
                        )
                    compat.bind_projection(candidate, receipt, self.candidate, self.receipt_bytes)
                    projected.mkdir()
                    (projected / "candidate.json").write_text(json.dumps(candidate))
                    (projected / "native-projection.json").write_text(json.dumps(receipt))
                for candidate_path, receipt_path in (
                    (self.restricted / "candidate.json", self.restricted / "native.json"),
                    (projected / "candidate.json", projected / "native-projection.json"),
                ):
                    with self.subTest(receipt=receipt_path.name):
                        output = self.root / f"package-{name}-{receipt_path.stem}"
                        result = self.promote(output, candidate_path, receipt_path)
                        if name != "identical":
                            self.assertNotEqual(result.returncode, 0)
                            self.assertIn(pin_error, result.stderr)
                            self.assertFalse(output.exists())
                            continue
                        self.assertEqual(result.returncode, 0, result.stderr)
                        archive = output / "opennebula-csi-0.6.0.tgz"
                        rendered = subprocess.check_output([
                            "helm", "template", "fixture", str(archive),
                            "--set", "inventoryController.enabled=true",
                            "--set", "credentials.existingSecret.name=fixture",
                        ], text=True)
                        inventory_images = [
                            container["image"]
                            for obj in yaml.safe_load_all(rendered) if obj and obj["kind"] == "Deployment"
                            for container in obj["spec"]["template"]["spec"]["containers"]
                            if container["name"] == "inventory-controller"
                        ]
                        self.assertEqual(inventory_images, [inventory_pin])


if __name__ == "__main__":
    unittest.main()
