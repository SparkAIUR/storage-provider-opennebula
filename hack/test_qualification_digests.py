"""Runtime image digest admission through `qualify` and the rollout supervisor.

Oracles: the OCI digest grammar (`sha256:` + 64 lowercase hex, compared whole)
and the Kubernetes CRI `imageID` forms (`repo@sha256:...` from containerd and
CRI-O, `docker-pullable://repo@sha256:...` from dockershim). A substring match,
a partial or blank alias, or any candidate pin used as an alias is wrong.
"""

import copy
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import test_release_compatibility as compat
import test_upgrade_evidence as fixtures
from supervise_rollout import main as supervise, pod_ready, replacement_ready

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

    def set_image_reference(self, name, reference):
        self.candidate["images"][name] = reference
        self.receipt["images"][name] = reference
        for result in self.receipt["clusters"].values():
            bundle = result["readback"]
            pods = bundle["nodePods"]["items"] + bundle["controlPods"]["items"]
            for pod in pods:
                names = [container["name"] for container in pod["spec"]["containers"]]
                if name in names:
                    compat.set_pod_images(pod, self.candidate["images"], names)
            for workload in ("controller", "inventory"):
                for container in bundle[workload]["spec"]["template"]["spec"]["containers"]:
                    if container["name"] == name:
                        container["image"] = reference
        self.rebind()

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
            "[fd00::1]/" + repository + "@" + self.digest,
            "docker-pullable://[fd00::1]:5000/" + repository + "@" + self.digest,
        ):
            with self.subTest(image_id=image_id):
                self.set_driver_image_id(image_id)
                self.assert_qualifies()

    def test_architecture_resolution_needs_a_validated_alias(self):
        self.prepare()
        self.set_driver_image_id("docker.io/nudevco/opennebula-csi@" + self.platform)
        self.assert_refused("container not ready at candidate digest")
        self.candidate["resolvedImageDigests"] = {self.driver: [self.platform]}
        self.rebind()
        self.set_driver_image_id("docker.io/nudevco/opennebula-csi@" + self.platform)
        self.assert_qualifies()

    def test_ipv6_candidate_pin_qualifies(self):
        self.prepare()
        candidate_pin = "[fd00::1]:5000/csi/driver@" + self.digest
        self.set_image_reference("opennebula-csi", candidate_pin)
        self.set_image_reference("inventory-controller", candidate_pin)
        self.assert_qualifies()
        projected_candidate = self.root / "projected-candidate.json"
        projection = self.root / "projection.json"
        result = self.run_tool(
            "upgrade_evidence.py", "project",
            "--candidate", str(self.restricted / "candidate.json"),
            "--evidence", str(self.restricted / "native.json"),
            "--candidate-output", str(projected_candidate),
            "--evidence-output", str(projection),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(projected_candidate.read_text())["images"]["opennebula-csi"], candidate_pin)
        approval = self.root / "reviewed-hashes.json"
        approval.write_text(result.stdout)
        result = self.run_tool(
            "upgrade_evidence.py", "qualify", "--public",
            "--candidate", str(projected_candidate), "--evidence", str(projection),
            "--approval-file", str(approval),
        )
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)

    def test_mirror_pins_with_same_digest_cannot_share_an_alias(self):
        self.prepare()
        mirror = "mirror.example/opennebula-csi@" + self.digest
        self.set_image_reference("csi-provisioner", mirror)
        self.assert_qualifies()
        self.candidate["resolvedImageDigests"] = {self.driver: [self.platform]}
        self.rebind()
        self.set_driver_image_id("mirror.example/opennebula-csi@" + self.platform)
        self.assert_qualifies()
        cases = (
            ({self.driver: [self.platform], mirror: [self.platform]}, "claimed by more than one candidate image"),
            ({self.driver: [self.digest]}, "candidate image's pinned digest"),
            ({mirror: [self.digest]}, "candidate image's pinned digest"),
        )
        for aliases, message in cases:
            with self.subTest(aliases=aliases):
                self.candidate["resolvedImageDigests"] = aliases
                self.rebind()
                self.assert_refused(message)

    def test_stable_requires_the_shared_inventory_pin_but_accepts_runtime_mirrors(self):
        self.prepare()
        inventory = self.receipt["clusters"]["hpldb"]["readback"]["controlPods"]["items"][1]
        inventory["status"]["containerStatuses"][0]["imageID"] = "mirror.example/csi@" + self.digest
        self.write_receipt()
        self.assert_qualifies()

        self.set_image_reference("inventory-controller", "mirror.example/csi@" + self.digest)
        self.assert_refused("inventory controller must share the exact CSI driver image reference")
        result = self.qualify()
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)

        self.set_image_reference("inventory-controller", self.driver.rsplit("@", 1)[0] + "@" + self.platform)
        self.assert_refused("inventory controller must share the exact CSI driver image reference")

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
                self.assert_refused("unknown or ambiguous runtime image ID")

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
            ({self.driver: [self.digest]}, "candidate image's pinned digest"),
            ({self.driver: [provisioner_digest]}, "candidate image's pinned digest"),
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
        self.assert_refused("candidate image's pinned digest")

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
        self.assertEqual(self.ready("docker-pullable://" + driver)["metadata"]["uid"], "new-0")
        candidate = dict(self.candidate, resolvedImageDigests={driver: [H + "d" * 64]})
        self.assertEqual(self.ready("registry/driver@" + H + "d" * 64, candidate)["metadata"]["uid"], "new-0")

    def test_replacement_requires_unambiguous_status_and_no_deletion(self):
        driver = self.candidate["images"]["driver"]
        for case in ("duplicate status", "duplicate declaration", "terminating", "Ready=False"):
            with self.subTest(case=case):
                pod = self.replacement(driver)[0]
                statuses = pod["status"]["containerStatuses"]
                if case == "duplicate status":
                    statuses.insert(0, dict(statuses[0], imageID="registry/driver@" + H + "f" * 64))
                elif case == "duplicate declaration":
                    pod["spec"]["containers"].append(pod["spec"]["containers"][0].copy())
                elif case == "terminating":
                    pod["metadata"]["deletionTimestamp"] = "2026-01-02T00:00:00Z"
                else:
                    pod["status"]["conditions"][0]["status"] = "False"
                self.assertFalse(pod_ready(pod))
                with self.assertRaisesRegex(ValueError, "replacement not ready"):
                    replacement_ready([pod], "old", "ds", "0", "ds-new", self.candidate)

    def test_bad_candidate_fails_before_any_live_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            candidate_file, drain = Path(tmp) / "candidate.json", Path(tmp) / "drain.json"
            drain.write_text("{}")
            flags = (
                "supervise_rollout.py", "--context", "hpldb", "--node", "0",
                "--candidate", str(candidate_file), "--drain", str(drain),
            )
            driver = self.candidate["images"]["driver"]
            invalid_candidates = (
                (dict(self.candidate, resolvedImageDigests={
                    driver: [H + "a" * 8],
                }), "resolved digest is not a complete sha256 digest"),
                (dict(self.candidate, resolvedImageDigests={
                    driver: [driver.rsplit("@", 1)[1]],
                }), "candidate image's pinned digest"),
                (dict(self.candidate, images={"driver": "registry/driver:latest"}), "candidate image is not pinned"),
            )
            for candidate, message in invalid_candidates:
                candidate_file.write_text(json.dumps(candidate))
                for mode in ((), ("--execute",)):
                    with (
                        self.subTest(mode=mode, message=message),
                        patch.object(sys, "argv", [*flags, *mode]),
                        patch("supervise_rollout.subprocess.check_output") as read,
                        patch("supervise_rollout.subprocess.run") as mutate,
                    ):
                        with self.assertRaisesRegex(ValueError, message):
                            supervise()
                        read.assert_not_called()
                        mutate.assert_not_called()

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
