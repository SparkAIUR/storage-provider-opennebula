"""The promoted package takes its files and appVersion from the qualified commit."""

import shutil
import subprocess
import sys
import tarfile
import unittest

import yaml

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


if __name__ == "__main__":
    unittest.main()
