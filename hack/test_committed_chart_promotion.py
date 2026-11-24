"""The promoted package takes its files and appVersion from the qualified commit."""

import json
import shutil
import subprocess
import sys
import tarfile
import unittest

import yaml

from qualification_projection import project_unchecked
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

    def test_promotion_refuses_an_independently_qualified_inventory_image(self):
        self.commit_chart()
        inventory_pin = "registry.example/inventory@sha256:" + "f" * 64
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
        candidate, projection = project_unchecked(self.receipt_bytes, self.receipt, self.candidate)
        public_candidate = self.root / "projected-candidate.json"
        public_receipt = self.root / "projection.json"
        public_candidate.write_text(json.dumps(candidate))
        public_receipt.write_text(json.dumps(projection))
        output = self.root / "package"
        for candidate_path, receipt_path in (
            (self.restricted / "candidate.json", self.restricted / "native.json"),
            (public_candidate, public_receipt),
        ):
            with self.subTest(receipt=receipt_path.name):
                result = self.promote(output, candidate_path, receipt_path)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("inventory controller must share the exact CSI driver image pin", result.stderr)
                self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
