"""Runtime image digest admission through `qualify` and the rollout supervisor.

Oracles: the OCI digest grammar (`sha256:` + 64 lowercase hex, compared whole)
and the Kubernetes CRI `imageID` forms (`repo@sha256:...` from containerd and
CRI-O, `docker-pullable://repo@sha256:...` from dockershim). A substring match,
a partial or blank alias, or a digest belonging to another image is wrong.
"""

import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import test_release_compatibility as compat
import test_upgrade_evidence as fixtures
from supervise_rollout import replacement_ready

H = "sha256:"


def canonical_sha256(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


class QualifyRuntimeDigestTest(unittest.TestCase):
    """Drive `upgrade_evidence.py qualify --stable` as both workflows do."""

    setUp = compat.ReleaseCompatibilityTest.setUp
    write_chart = compat.ReleaseCompatibilityTest.write_chart
    stable_assets = compat.ReleaseCompatibilityTest.stable_assets

    def write_receipt(self):
        """Restricted custody only; `qualify` validates the restricted originals."""
        (self.restricted / "native.json").write_text(json.dumps(self.receipt))
        (self.restricted / "candidate.json").write_text(json.dumps(self.candidate))
    run_tool = compat.ReleaseCompatibilityTest.run_tool
    qualify = compat.ReleaseCompatibilityTest.qualify

    def prepare(self, resolved=None):
        self.setUp()  # fresh fixture directory and readback for each scenario
        self.stable_assets("0.6.0-rc.1.one.7.4.2", provider="7.4.2")
        self.driver = self.candidate["images"]["opennebula-csi"]
        self.digest = self.driver.rsplit("@", 1)[1]
        self.platform = H + "e" * 64
        if resolved is not None:
            self.candidate["resolvedImageDigests"] = resolved
        self.rebind()

    def rebind(self):
        binding = canonical_sha256(self.candidate)
        self.receipt["candidateSHA256"] = binding
        for result in self.receipt["clusters"].values():
            result["readback"]["candidateSHA256"] = binding
        self.write_receipt()

    def set_driver_image_id(self, image_id, cluster="hpldb"):
        bundle = self.receipt["clusters"][cluster]["readback"]
        pods = bundle["nodePods"]["items"] + bundle["controlPods"]["items"]
        for pod in pods:
            for status in pod["status"]["containerStatuses"]:
                if status["name"] == "opennebula-csi":
                    status["imageID"] = image_id
        self.write_receipt()

    def assert_qualifies(self):
        result = self.qualify("--stable")
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)

    def assert_refused(self, message):
        result = self.qualify("--stable")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(message, result.stderr)

    def test_genuine_runtime_reference_forms_qualify(self):
        self.prepare()
        repository = self.driver.rsplit("@", 1)[0]
        for image_id in (
            self.driver,
            "docker.io/" + self.driver,
            "docker-pullable://" + self.driver,
            "docker-pullable://docker.io/" + self.driver,
            "mirror.example:5000/" + repository + "@" + self.digest,
        ):
            with self.subTest(image_id=image_id):
                self.set_driver_image_id(image_id)
                self.assert_qualifies()

    def test_architecture_resolution_needs_a_validated_alias(self):
        self.prepare()
        self.set_driver_image_id("docker.io/nudevco/opennebula-csi@" + self.platform)
        self.assert_refused("container not ready at candidate digest: opennebula-csi")
        self.candidate["resolvedImageDigests"] = {self.driver: [self.platform]}
        self.rebind()
        self.set_driver_image_id("docker.io/nudevco/opennebula-csi@" + self.platform)
        self.assert_qualifies()

    def test_digest_embedded_in_a_longer_runtime_id_is_refused(self):
        self.prepare()
        for image_id in (
            self.driver + "0",
            "attacker/" + self.digest + "@" + H + "f" * 64,
            "nudevco/opennebula-csi@" + self.digest + "@" + H + "f" * 64,
            "docker://" + self.digest,
            self.digest,
            "nudevco/opennebula-csi@" + self.digest[:-1],
            "nudevco/opennebula-csi@SHA256:" + self.digest[7:],
            "",
        ):
            with self.subTest(image_id=image_id):
                self.set_driver_image_id(image_id)
                self.assert_refused("runtime image ID: opennebula-csi")

    def test_blank_or_partial_aliases_are_refused(self):
        wrong = "nudevco/opennebula-csi@" + H + "b" * 64
        for aliases in ([""], [H + "b" * 8], ["b" * 64], [H], [H + "b" * 64 + " "]):
            with self.subTest(aliases=aliases):
                self.prepare({"nudevco/opennebula-csi@" + H + "7" * 64: aliases})
                self.set_driver_image_id(wrong)
                self.assert_refused("resolved digest is not a complete sha256 digest")

    def test_malformed_alias_maps_are_refused(self):
        provisioner = self.candidate_images_after_prepare()["csi-provisioner"]
        provisioner_digest = provisioner.rsplit("@", 1)[1]
        cases = [
            ([self.platform], "must map images to digests"),
            ({self.driver: self.platform}, "non-empty digest lists"),
            ({self.driver: []}, "non-empty digest lists"),
            ({self.driver: [self.platform, self.platform]}, "duplicate resolved digest"),
            ({"nudevco/opennebula-csi@" + H + "0" * 64: [self.platform]}, "non-candidate image"),
            ({self.driver: [provisioner_digest]}, "another candidate image's digest"),
            (
                {self.driver: [self.platform], provisioner: [self.platform]},
                "claimed by more than one candidate image",
            ),
        ]
        for resolved, message in cases:
            with self.subTest(resolved=resolved):
                self.prepare(resolved)
                self.assert_refused(message)

    def test_cross_image_alias_cannot_admit_another_image(self):
        provisioner = self.candidate_images_after_prepare()["csi-provisioner"]
        self.prepare({self.driver: [provisioner.rsplit("@", 1)[1]]})
        self.set_driver_image_id(provisioner)
        self.assert_refused("another candidate image's digest")

    def candidate_images_after_prepare(self):
        self.prepare()
        return dict(self.candidate["images"])


class SupervisorRuntimeDigestTest(unittest.TestCase):
    """The supervisor's replacement check shares `check_pod`."""

    setUp = fixtures.EvidenceTest.setUp

    def replacement(self, image_id):
        pods = copy.deepcopy(self.bundle["nodePods"]["items"])
        for index, pod in enumerate(pods):
            pod["metadata"]["uid"] = "new-" + str(index)
            pod["status"]["conditions"] = [{"type": "Ready", "status": "True"}]
            pod["status"]["containerStatuses"][0]["imageID"] = image_id
        return pods

    def ready(self, image_id, candidate=None):
        return replacement_ready(
            self.replacement(image_id), "old", "ds", "0", "ds-new", candidate or self.candidate
        )

    def test_exact_and_aliased_runtime_ids_are_admitted(self):
        driver = self.candidate["images"]["driver"]
        self.assertEqual(self.ready("docker-pullable://" + driver), "new-0")
        candidate = dict(self.candidate, resolvedImageDigests={driver: [H + "d" * 64]})
        self.assertEqual(self.ready("registry/driver@" + H + "d" * 64, candidate), "new-0")

    def test_substring_blank_and_unknown_runtime_ids_are_refused(self):
        driver = self.candidate["images"]["driver"]
        digest = driver.rsplit("@", 1)[1]
        for image_id in (driver + "ff", "x/" + digest + "@" + H + "f" * 64, digest, "", None):
            with self.subTest(image_id=image_id):
                with self.assertRaisesRegex(ValueError, "runtime image ID"):
                    self.ready(image_id)
        for aliases in ([""], [H + "f" * 10]):
            with self.subTest(aliases=aliases):
                candidate = dict(self.candidate, resolvedImageDigests={driver: aliases})
                with self.assertRaisesRegex(ValueError, "complete sha256"):
                    self.ready("registry/driver@" + H + "f" * 64, candidate)


if __name__ == "__main__":
    unittest.main()
