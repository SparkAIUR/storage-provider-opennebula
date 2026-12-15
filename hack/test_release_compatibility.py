import copy
import hashlib
import io
import json
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path

import test_upgrade_evidence as fixtures
from qualification_projection import canonical_sha256, project
from release_compatibility import build_record, store_record


RUNS_URL = "https://github.com/SparkAIUR/storage-provider-opennebula/actions/runs"
NATIVE_CLUSTER_SCOPE = (
    ("hpldb", 3, "1.36"),
    ("hplsvc", 10, "1.35"),
    ("bravo", 13, "1.35"),
)


def raw_sha256(data):
    return hashlib.sha256(data).hexdigest()


def set_node_count(bundle, count):
    bundle["daemonset"]["status"].update(
        desiredNumberScheduled=count,
        updatedNumberScheduled=count,
        numberReady=count,
        numberAvailable=count,
    )
    template = bundle["nodePods"]["items"][0]
    pods = [copy.deepcopy(template) for _ in range(count)]
    for index, pod in enumerate(pods):
        pod["metadata"]["uid"] = f"pod-{index}"
        pod["spec"]["nodeName"] = str(index)
    bundle["nodePods"]["items"] = pods


def set_pod_images(pod, images, names):
    containers = [{"name": name, "image": images[name]} for name in names]
    pod["spec"]["containers"] = containers
    pod["status"]["containerStatuses"] = [
        {"name": container["name"], "ready": True, "imageID": container["image"]}
        for container in containers
    ]


def bind_projection(candidate, receipt, restricted_candidate, restricted_bytes):
    candidate["restrictedCandidateSHA256"] = canonical_sha256(restricted_candidate)
    receipt["restrictedCandidateSHA256"] = candidate["restrictedCandidateSHA256"]
    receipt["restrictedEvidenceSHA256"] = raw_sha256(restricted_bytes)
    receipt["candidateSHA256"] = canonical_sha256(candidate)
    for cluster in receipt["clusters"].values():
        cluster["readback"]["candidateSHA256"] = receipt["candidateSHA256"]


def reuse_projected_cluster_uid(candidate, receipt):
    uid = candidate["clusterUIDs"]["hplsvc"]
    candidate["clusterUIDs"]["bravo"] = uid
    receipt["clusters"]["bravo"]["readback"]["clusterUID"] = uid


class ReleaseCompatibilityTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.assets = self.root / "assets"
        self.assets.mkdir()
        # The protected workflow artifact (projection) and restricted operator custody.
        self.qualification = self.root / "qualification"
        self.qualification.mkdir()
        self.restricted = self.root / "restricted"
        self.restricted.mkdir()
        self.records = self.root / "records"
        self.records.mkdir()
        self.readback = {
            "csiTag": "v0.6.0-rc.4",
            "openNebulaVersion": "7.4.0",
            "profile": "opennebula-74-upgrade/v1",
            "exclusions": [
                "detached-disk-growth",
                "disk-snapshots",
                "affected-persistent-system-self-growth-reattach",
            ],
            "sourceCommit": "b" * 40,
            "sourceTree": "c" * 40,
            "imageDigest": "sha256:" + "a" * 64,
            "publication": {"releaseId": 314, "runId": 111, "runAttempt": 1},
        }

    def write_chart(self, version, app_version):
        path = self.assets / f"opennebula-csi-{version}.tgz"
        metadata = f"name: opennebula-csi\nversion: {version}\nappVersion: {app_version}\n"
        with tarfile.open(path, "w:gz") as archive:
            member = tarfile.TarInfo("opennebula-csi/Chart.yaml")
            member.size = len(metadata)
            archive.addfile(member, io.BytesIO(metadata.encode()))
        self.readback["chartSHA256"] = raw_sha256(path.read_bytes())

    def candidate_assets(self, tag="v0.6.0-rc.4"):
        self.readback["csiTag"] = tag
        self.write_chart(tag[1:], tag)
        for name, value in {
            "source-commit.txt": self.readback["sourceCommit"],
            "source-tree.txt": self.readback["sourceTree"],
            "image.txt": "ghcr.io/sparkaiur/opennebula-csi@" + self.readback["imageDigest"],
        }.items():
            (self.assets / name).write_text(value + "\n")
        sums = "".join(
            f"{raw_sha256(p.read_bytes())}  _candidate/{p.name}\n"
            for p in sorted(self.assets.iterdir())
        )
        (self.assets / "SHA256SUMS").write_text(sums)
        self.readback["evidence"] = {"sha256": raw_sha256(sums.encode())}

    def stable_assets(self, candidate_version="0.6.0-rc.4", provider="7.4.0"):
        fixtures.EvidenceTest.setUp(self)
        self.candidate["chartVersion"] = candidate_version
        self.candidate["chartArchiveSHA256"] = raw_sha256(b"approved chart")
        self.readback["openNebulaVersion"] = provider
        self.readback["imageDigest"] = "sha256:" + "7" * 64
        driver_image = "nudevco/opennebula-csi@" + self.readback["imageDigest"]
        images = {
            "opennebula-csi": driver_image,
            "inventory-controller": driver_image,
            **{
                name: f"registry.k8s.io/sig-storage/{repository}@sha256:{digit * 64}"
                for name, repository, digit in (
                    ("csi-provisioner", "csi-provisioner", "1"),
                    ("csi-attacher", "csi-attacher", "2"),
                    ("csi-resizer", "csi-resizer", "3"),
                    ("csi-node-driver-registrar", "csi-node-driver-registrar", "4"),
                    ("liveness-probe", "livenessprobe", "5"),
                    ("csi-snapshotter", "csi-snapshotter", "6"),
                )
            },
        }
        self.candidate["images"] = images
        self.bundle["daemonset"]["metadata"]["name"] = "opennebula-csi-node"
        self.bundle["revisions"]["items"][0]["metadata"]["name"] = "opennebula-csi-node-ds-new"
        for pod in self.bundle["nodePods"]["items"]:
            set_pod_images(pod, images, ("opennebula-csi", "csi-node-driver-registrar", "liveness-probe"))
        controller, inventory = self.bundle["controlPods"]["items"]
        set_pod_images(controller, images, (
            "opennebula-csi", "csi-provisioner", "csi-attacher", "csi-resizer", "liveness-probe",
        ))
        set_pod_images(inventory, images, ("inventory-controller",))
        for workload, pod in (("controller", controller), ("inventory", inventory)):
            resource = self.bundle[workload]
            resource["metadata"]["name"] = f"opennebula-csi-{workload}"
            resource["spec"]["template"]["spec"]["containers"] = copy.deepcopy(pod["spec"]["containers"])
        self.readback["csiTag"] = "v0.6.0"
        self.readback["exclusions"].pop()
        self.readback["publication"]["releaseId"] = 315
        self.readback["evidence"] = {"runId": 222, "runAttempt": 3}
        self.write_chart("0.6.0", "v" + candidate_version)
        (self.restricted / "candidate.json").write_text(json.dumps(self.candidate))
        candidate_sha = raw_sha256(json.dumps(
            self.candidate, sort_keys=True, separators=(",", ":")
        ).encode())
        self.receipt = {
            "kind": "OpenNebulaNativeQualification/v1",
            "sourceCommit": self.candidate["sourceCommit"],
            "sourceTree": self.candidate["sourceTree"],
            "candidateSHA256": candidate_sha,
            "images": self.candidate["images"],
            "providerVersion": provider,
            "approval": {"operator": "OFFLINE FIXTURE", "changeReference": "TEST ONLY"},
            "clusters": {},
        }
        for i, (cluster, count, minor) in enumerate(NATIVE_CLUSTER_SCOPE, start=1):
            stamp = f"2026-01-{i + 1:02d}T00:00:00+00:00"
            bundle = copy.deepcopy(self.bundle)
            bundle.update(
                cluster=cluster,
                clusterUID=cluster,
                capturedAt=stamp,
                candidateSHA256=candidate_sha,
                kubernetesVersion=f"v{minor}.0",
            )
            bundle["helmRelease"]["status"]["lastAttemptedRevision"] = candidate_version
            set_node_count(bundle, count)
            self.receipt["clusters"][cluster] = {
                "result": "passed",
                "observationStartedAt": f"2026-01-{i:02d}T00:00:00+00:00",
                "observationEndedAt": stamp,
                "disposableVolumesOnly": True,
                "readback": bundle,
                "tests": {gate: {
                    "result": "passed", "commands": ["OFFLINE FIXTURE"],
                    "backendReceiptsSHA256": "a" * 64, "artifactURI": "fixture:NOT-NATIVE",
                } for gate in (
                    "createDelete", "attachDetach", "attachedExpandReattach",
                    "cloneResponseLoss", "cephfsRecovery", "lookupFaults",
                    "quarantinePreserved", "fuseDrain", "detachedGrowthRejected",
                    "diskSnapshotsRejected",
                )},
            }
        self.write_receipt()

    def write_restricted_receipt(self):
        binding = canonical_sha256(self.candidate)
        self.receipt["candidateSHA256"] = binding
        for cluster in self.receipt["clusters"].values():
            cluster["readback"]["candidateSHA256"] = binding
        data = (json.dumps(self.receipt) + "\n").encode()
        (self.restricted / "native.json").write_bytes(data)
        (self.restricted / "candidate.json").write_text(json.dumps(self.candidate))
        return data

    def write_receipt(self):
        candidate, projection = project(self.write_restricted_receipt(), self.candidate)
        (self.qualification / "candidate.json").write_text(json.dumps(candidate))
        self.write_projection(projection)

    def change_projection(self, change):
        candidate_path = self.qualification / "candidate.json"
        candidate = json.loads(candidate_path.read_bytes())
        projection = json.loads((self.qualification / "native-projection.json").read_bytes())
        change(candidate, projection)
        bind_projection(candidate, projection, self.candidate, self.write_restricted_receipt())
        candidate_path.write_text(json.dumps(candidate))
        self.write_projection(projection)

    def write_projection(self, projection):
        data = (json.dumps(projection) + "\n").encode()
        (self.qualification / "native-projection.json").write_bytes(data)
        self.readback["evidence"]["sha256"] = raw_sha256(data)

    def readback_bytes(self):
        return (json.dumps(self.readback) + "\n").encode()

    def record(self, qualification=None):
        data = self.readback_bytes()
        return build_record(data, raw_sha256(data), self.assets, qualification)

    def run_cli(self, *modes, qualification=None):
        data = self.readback_bytes()
        readback = self.root / "readback.json"
        readback.write_bytes(data)
        options = [
            "--readback", str(readback), "--approved-readback-sha256", raw_sha256(data),
            "--release-assets", str(self.assets), "--record-dir", str(self.records),
        ]
        if qualification is not None:
            options.extend(("--qualification", str(qualification)))
        for mode in modes:
            subprocess.run(
                [sys.executable, str(Path(__file__).with_name("release_compatibility.py")), mode, *options],
                check=True,
                capture_output=True,
            )
        return data

    def assert_hash_bindings(self, record, chart, readback, evidence):
        self.assertEqual(record["chart"]["sha256"], raw_sha256(chart.read_bytes()))
        self.assertEqual(record["publication"]["readbackSHA256"], raw_sha256(readback))
        self.assertEqual(record["evidence"]["sha256"], raw_sha256(evidence.read_bytes()))

    def assert_failed_attached_expansion_is_rejected(self, cluster, record_path):
        self.receipt["clusters"][cluster]["tests"]["attachedExpandReattach"]["result"] = "failed"
        self.change_projection(lambda _, receipt: receipt["clusters"][cluster]["tests"][
            "attachedExpandReattach"
        ].update(result="failed"))
        error = "native receipt failed the complete stable contract"
        with self.assertRaisesRegex(ValueError, error) as rejected:
            self.record(self.qualification)
        self.assertEqual(
            str(rejected.exception.__cause__),
            "missing or invalid captured native test evidence: attachedExpandReattach",
        )

        original = record_path.read_bytes()
        for mode in ("verify", "author"):
            with self.subTest(mode=mode):
                if mode == "author":
                    record_path.unlink()
                with self.assertRaises(subprocess.CalledProcessError) as rejected:
                    self.run_cli(mode, qualification=self.qualification)
                result = rejected.exception
                self.assertEqual((result.returncode, result.stdout, result.stderr), (1, b"", (error + "\n").encode()))
                if mode == "verify":
                    self.assertEqual(record_path.read_bytes(), original)
                else:
                    self.assertEqual(list(self.records.iterdir()), [])

    def test_candidate_cli_and_immutable_retry(self):
        self.candidate_assets()
        data = self.run_cli("author", "author", "verify")
        path = self.records / "release-compatibility-7.4.0-csi.0.6.0-rc.4.json"
        original = path.read_bytes()
        record = json.loads(original)
        self.assertEqual(record["status"], "target-only")
        publication_url = f"{RUNS_URL}/111/attempts/1"
        self.assertEqual(record["publication"]["releaseId"], 314)
        self.assertEqual(record["publication"]["url"], publication_url)
        self.assertEqual(record["evidence"]["url"], publication_url)
        self.assert_hash_bindings(
            record, self.assets / "opennebula-csi-0.6.0-rc.4.tgz", data, self.assets / "SHA256SUMS",
        )

        self.readback["publication"]["runAttempt"] = 2
        with self.assertRaisesRegex(ValueError, "approved readback hash differs"):
            build_record(self.readback_bytes(), raw_sha256(data), self.assets)
        with self.assertRaisesRegex(ValueError, "immutable record differs"):
            store_record(self.records, self.record(), verify=False)
        self.readback["publication"]["runAttempt"] = 1
        self.readback["publication"]["releaseId"] = 315
        for verify in (False, True):
            with self.assertRaisesRegex(ValueError, "immutable record differs"):
                store_record(self.records, self.record(), verify=verify)
        self.readback["publication"]["releaseId"] = 314
        self.assertEqual(path.read_bytes(), original)

        excluded = self.readback["exclusions"].pop()
        with self.assertRaisesRegex(ValueError, "scope differs"):
            self.record()
        self.readback["exclusions"].append(excluded)
        self.assertEqual(self.record()["status"], "target-only")
        (self.assets / "source-tree.txt").write_text("e" * 40 + "\n")
        with self.assertRaisesRegex(ValueError, "source-tree.txt differs"):
            self.record()

    def test_stable_requires_exact_native_patch_and_complete_contract(self):
        self.stable_assets()
        with self.assertRaisesRegex(ValueError, "requires protected native evidence"):
            self.record()
        data = self.run_cli("author", "verify", qualification=self.qualification)
        path = self.records / "release-compatibility-7.4.0-csi.0.6.0.json"
        record = json.loads(path.read_bytes())
        self.assertEqual(record["discoveryRef"], "7.4.0-csi.0.6.0")
        self.assertEqual(record["status"], "native-verified")
        self.assertEqual(record["chart"]["appVersion"], "v0.6.0-rc.4")
        self.assertEqual(record["publication"]["releaseId"], 315)
        self.assertEqual(record["publication"]["url"], f"{RUNS_URL}/111/attempts/1")
        self.assertEqual(record["evidence"]["url"], f"{RUNS_URL}/222/attempts/3")
        driver_digests = set()
        for cluster in self.receipt["clusters"].values():
            bundle = cluster["readback"]
            pods = bundle["nodePods"]["items"] + bundle["controlPods"]["items"]
            for pod in pods:
                (driver_status,) = (
                    status for status in pod["status"]["containerStatuses"]
                    if status["name"] in ("opennebula-csi", "inventory-controller")
                )
                driver_digests.add(driver_status["imageID"].split("@", 1)[1])
        (observed_digest,) = driver_digests
        self.assertEqual(record["images"], [
            f"ghcr.io/sparkaiur/opennebula-csi@{observed_digest}",
            f"docker.io/nudevco/opennebula-csi@{observed_digest}",
        ])
        self.assert_hash_bindings(
            record, self.assets / "opennebula-csi-0.6.0.tgz", data,
            self.qualification / "native-projection.json",
        )
        self.assertNotIn("OFFLINE FIXTURE", json.dumps(record))
        self.assertNotIn("fixture:NOT-NATIVE", json.dumps(record))

        for field, changed, error in (
            ("sourceTree", "e" * 40, "qualified source identity differs"),
            ("imageDigest", "sha256:" + "e" * 64, "qualified image differs"),
            ("chartSHA256", "e" * 64, "published chart hash differs"),
        ):
            with self.subTest(field=field):
                original = self.readback[field]
                self.readback[field] = changed
                with self.assertRaisesRegex(ValueError, error):
                    self.record(self.qualification)
                self.readback[field] = original
        self.readback["openNebulaVersion"] = "7.4.2"
        with self.assertRaisesRegex(ValueError, "native provider patch differs"):
            self.record(self.qualification)
        self.readback["openNebulaVersion"] = "7.4.0"
        self.receipt["clusters"]["bravo"]["tests"]["attachedExpandReattach"]["result"] = "guarded"
        approved_hash = self.readback["evidence"]["sha256"]
        self.change_projection(lambda _, receipt: receipt["clusters"]["bravo"]["tests"][
            "attachedExpandReattach"
        ].update(result="guarded"))
        changed_hash = self.readback["evidence"]["sha256"]
        self.readback["evidence"]["sha256"] = approved_hash
        with self.assertRaisesRegex(ValueError, "native receipt hash differs"):
            self.record(self.qualification)
        self.readback["evidence"]["sha256"] = changed_hash
        with self.assertRaisesRegex(ValueError, "complete stable contract"):
            self.record(self.qualification)
        self.assert_failed_attached_expansion_is_rejected("bravo", path)

    def test_canonical_candidate_names_the_bound_provider_patch(self):
        tag = "v0.6.0-rc.1.one.7.4.2"
        self.readback["openNebulaVersion"] = "7.4.2"
        self.readback["exclusions"].pop()
        self.candidate_assets(tag)
        self.run_cli("author", "author", "verify")
        path = self.records / "release-compatibility-7.4.2-csi.0.6.0-rc.1.json"
        record = json.loads(path.read_bytes())
        self.assertEqual(record["status"], "target-only")
        self.assertEqual(record["openNebulaVersion"], "7.4.2")
        self.assertEqual(record["discoveryRef"], "7.4.2-csi.0.6.0-rc.1")
        self.assertEqual(record["csiTag"], tag)
        self.assertEqual(record["chart"]["version"], "0.6.0-rc.1.one.7.4.2")
        self.assertEqual(record["chart"]["appVersion"], tag)
        self.assertTrue(record["chart"]["url"].endswith(
            "/charts/candidates/opennebula-csi-0.6.0-rc.1.one.7.4.2.tgz"
        ))

        # The readback cannot rebind a canonical candidate to another patch, even
        # with the exclusions that patch would otherwise require.
        self.readback["openNebulaVersion"] = "7.4.0"
        self.readback["exclusions"].append("affected-persistent-system-self-growth-reattach")
        with self.assertRaisesRegex(ValueError, "CSI tag targets a different OpenNebula patch"):
            self.record()
        self.assertEqual(json.loads(path.read_bytes()), record)

    def test_archived_rc4_keeps_its_original_provider_patch(self):
        self.candidate_assets("v0.6.0-rc.4")
        self.assertEqual(self.record()["discoveryRef"], "7.4.0-csi.0.6.0-rc.4")
        self.readback["openNebulaVersion"] = "7.4.2"
        self.readback["exclusions"].pop()
        with self.assertRaisesRegex(ValueError, "CSI tag targets a different OpenNebula patch"):
            self.record()

    def test_other_legacy_candidate_takes_its_target_from_readback(self):
        self.readback["openNebulaVersion"] = "7.4.2"
        self.readback["exclusions"].pop()
        self.candidate_assets("v0.6.0-rc.3")
        self.assertEqual(self.record()["discoveryRef"], "7.4.2-csi.0.6.0-rc.3")

    def test_qualified_rc4_alias_cannot_claim_the_archived_reference(self):
        self.candidate_assets("v0.6.0-rc.4.one.7.4.0")
        with self.assertRaisesRegex(ValueError, "CSI tag targets a different OpenNebula patch"):
            self.record()

    def test_opennebula_742_rc1_reference_is_reserved_for_provider_qualified_tag(self):
        self.candidate_assets("v0.6.0-rc.1")
        self.assertEqual(self.record()["discoveryRef"], "7.4.0-csi.0.6.0-rc.1")
        self.readback["openNebulaVersion"] = "7.4.2"
        self.readback["exclusions"].pop()
        with self.assertRaisesRegex(ValueError, "CSI tag targets a different OpenNebula patch"):
            self.record()

    def test_malformed_or_suffixed_release_tags_are_rejected(self):
        self.candidate_assets()
        for tag in (
            "v0.6.0.one.7.4.2",
            "v0.6.0-one.7.4.2",
            "v0.6.0+one.7.4.2",
            "v0.6.0-rc.1.one.7.4",
            "v0.6.0-rc.1.one.7.4.2.1",
            "v0.6.0-rc.1.one.7.5.0",
            "v0.6.0-rc.1.one.8.0.0",
            "v0.6.0-rc.1.on.7.4.2",
            "v0.6.0-rc.0.one.7.4.2",
            "0.6.0-rc.1.one.7.4.2",
        ):
            with self.subTest(tag=tag):
                self.readback["csiTag"] = tag
                with self.assertRaisesRegex(ValueError, "expected a canonical CSI release tag"):
                    self.record()

    def test_stable_keeps_canonical_name_and_native_contract_for_canonical_candidate(self):
        candidate_tag = "v0.6.0-rc.1.one.7.4.2"
        self.stable_assets(candidate_tag[1:], provider="7.4.2")
        with self.assertRaisesRegex(ValueError, "requires protected native evidence"):
            self.record()
        self.run_cli("author", "verify", qualification=self.qualification)
        path = self.records / "release-compatibility-7.4.2-csi.0.6.0.json"
        record = json.loads(path.read_bytes())
        self.assertEqual(record["status"], "native-verified")
        self.assertEqual(record["csiTag"], "v0.6.0")
        self.assertEqual(record["discoveryRef"], "7.4.2-csi.0.6.0")
        self.assertEqual(record["chart"]["version"], "0.6.0")
        self.assertEqual(record["chart"]["appVersion"], candidate_tag)
        self.assertTrue(record["chart"]["url"].endswith("/charts/qualified/opennebula-csi-0.6.0.tgz"))

        # A stable tag never carries the target suffix.
        for tag in ("v0.6.0.one.7.4.2", "v0.6.0-one.7.4.2"):
            with self.subTest(tag=tag):
                self.readback["csiTag"] = tag
                with self.assertRaisesRegex(ValueError, "expected a canonical CSI release tag"):
                    self.record(self.qualification)
        self.readback["csiTag"] = "v0.6.0"

        # Native evidence for another patch cannot promote this candidate, whether
        # the receipt disagrees with the readback or both disagree with the candidate.
        self.readback["openNebulaVersion"] = "7.4.0"
        with self.assertRaisesRegex(ValueError, "native provider patch differs"):
            self.record(self.qualification)
        self.receipt["providerVersion"] = "7.4.0"
        self.change_projection(lambda _, receipt: receipt.update(providerVersion="7.4.0"))
        with self.assertRaisesRegex(
            ValueError, "qualified candidate targets a different OpenNebula patch"
        ):
            self.record(self.qualification)
        self.readback["openNebulaVersion"] = self.receipt["providerVersion"] = "7.4.2"
        self.write_receipt()
        self.assertEqual(self.record(self.qualification), record)

        self.receipt["clusters"]["hpldb"]["tests"]["attachedExpandReattach"]["result"] = "guarded"
        self.change_projection(lambda _, receipt: receipt["clusters"]["hpldb"]["tests"][
            "attachedExpandReattach"
        ].update(result="guarded"))
        with self.assertRaisesRegex(ValueError, "complete stable contract"):
            self.record(self.qualification)
        self.assert_failed_attached_expansion_is_rejected("hpldb", path)

    def run_tool(self, script, *arguments):
        return subprocess.run(
            [sys.executable, str(Path(__file__).with_name(script)), *arguments],
            capture_output=True,
            text=True,
        )

    def qualify(self, *flags):
        """Run the receipt check exactly as the qualification and promotion workflows do."""
        return self.run_tool(
            "upgrade_evidence.py", "qualify", *flags,
            "--candidate", str(self.restricted / "candidate.json"),
            "--evidence", str(self.restricted / "native.json"),
        )

    def set_receipt_provider(self, provider):
        self.receipt["providerVersion"] = provider
        self.write_restricted_receipt()

    def test_qualify_binds_native_receipt_to_the_candidate_target(self):
        mismatch = "native provider patch differs from the candidate target"
        self.stable_assets("0.6.0-rc.1.one.7.4.2", provider="7.4.2")
        for flags in ((), ("--stable",)):
            with self.subTest(flags=flags, provider="7.4.2"):
                result = self.qualify(*flags)
                self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)

        # Every other receipt field still matches the candidate. 7.4.20 guards
        # against comparing by prefix.
        for provider in ("7.4.0", "7.4.20"):
            self.set_receipt_provider(provider)
            for flags in ((), ("--stable",)):
                with self.subTest(flags=flags, provider=provider):
                    result = self.qualify(*flags)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(mismatch, result.stderr)
            with self.subTest(tool="promote_chart.py", provider=provider):
                result = self.run_tool(
                    "promote_chart.py",
                    "--candidate", str(self.restricted / "candidate.json"),
                    "--receipt", str(self.restricted / "native.json"),
                    "--version", "0.6.0", "--output", str(self.root / "stable"),
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(mismatch, result.stderr)
                self.assertFalse((self.root / "stable").exists())

        # The exact patch does not relax the rest of the stable contract.
        self.set_receipt_provider("7.4.2")
        set_node_count(self.receipt["clusters"]["hplsvc"]["readback"], 9)
        self.write_restricted_receipt()
        result = self.qualify("--stable")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("node rollout incomplete", result.stderr)

    def test_qualify_preserves_legacy_candidate_receipts(self):
        self.stable_assets("0.6.0-rc.4", provider="7.4.0")
        for flags in ((), ("--stable",)):
            result = self.qualify(*flags)
            self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
        self.set_receipt_provider("7.4.2")
        for flags in ((), ("--stable",)):
            result = self.qualify(*flags)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("native provider patch differs from the candidate target", result.stderr)
        result = self.run_tool(
            "promote_chart.py",
            "--candidate", str(self.restricted / "candidate.json"),
            "--receipt", str(self.restricted / "native.json"),
            "--version", "0.6.0", "--output", str(self.root / "stable"),
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("native provider patch differs from the candidate target", result.stderr)
        self.assertFalse((self.root / "stable").exists())
        alias = "0.6.0-rc.4.one.7.4.0"
        self.candidate["chartVersion"] = alias
        self.receipt["providerVersion"] = "7.4.0"
        for cluster in self.receipt["clusters"].values():
            cluster["readback"]["helmRelease"]["status"]["lastAttemptedRevision"] = alias
        self.write_restricted_receipt()
        for flags in ((), ("--stable",)):
            result = self.qualify(*flags)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("native provider patch differs from the candidate target", result.stderr)
        self.change_projection(lambda candidate, _: candidate.update(chartVersion=alias))
        self.write_chart("0.6.0", "v" + alias)
        with self.assertRaisesRegex(ValueError, "qualified candidate targets a different OpenNebula patch"):
            self.record(self.qualification)
        self.stable_assets("0.6.0-rc.3", provider="7.4.2")
        result = self.qualify("--stable")
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
        for provider in ("7.5.0", "7.4.", "7.4.01"):
            with self.subTest(provider=provider):
                self.set_receipt_provider(provider)
                result = self.qualify("--stable")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("unsupported provider", result.stderr)
        self.set_receipt_provider("7.4.0")
        hplsvc = self.receipt["clusters"]["hplsvc"]
        hplsvc["observationStartedAt"] = self.receipt["clusters"]["hpldb"]["observationStartedAt"]
        self.write_restricted_receipt()
        result = self.qualify("--stable")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("qualification order differs", result.stderr)

    def test_qualify_rejects_a_candidate_version_it_cannot_parse(self):
        self.stable_assets()
        self.candidate["chartVersion"] = "0.6.0-rc.1.one.7.4"
        self.write_restricted_receipt()
        result = self.qualify("--stable")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("candidate chart version is not a release candidate version", result.stderr)

    def test_release_id_must_be_a_positive_integer(self):
        self.candidate_assets()
        for release_id in (0, -1, True, 314.0, "314"):
            with self.subTest(release_id=release_id):
                self.readback["publication"]["releaseId"] = release_id
                with self.assertRaisesRegex(ValueError, "invalid GitHub release ID"):
                    self.record()

    def test_stable_rejects_nine_node_hplsvc(self):
        self.stable_assets()
        bundle = self.receipt["clusters"]["hplsvc"]["readback"]
        set_node_count(bundle, 9)
        def omit_projected_node(_, receipt):
            readback = receipt["clusters"]["hplsvc"]["readback"]
            readback["nodePods"]["items"].pop()
            for field in ("desiredNumberScheduled", "updatedNumberScheduled", "numberReady", "numberAvailable"):
                readback["daemonset"]["status"][field] = 9

        self.change_projection(omit_projected_node)
        with self.assertRaisesRegex(ValueError, "complete stable contract"):
            self.record(self.qualification)

    def test_stable_record_rejects_reused_cluster_identity(self):
        self.stable_assets()
        uid = self.candidate["clusterUIDs"]["hplsvc"]
        self.candidate["clusterUIDs"]["bravo"] = uid
        self.receipt["clusters"]["bravo"]["readback"]["clusterUID"] = uid
        self.change_projection(reuse_projected_cluster_uid)
        with self.assertRaisesRegex(ValueError, "complete stable contract") as rejected:
            self.record(self.qualification)
        self.assertEqual(
            str(rejected.exception.__cause__),
            "stable qualification requires distinct, non-empty cluster UIDs",
        )

    def test_stable_entrypoints_reject_duplicate_controller_pod(self):
        self.stable_assets()
        bundle = self.receipt["clusters"]["hpldb"]["readback"]
        bundle["controller"]["spec"]["replicas"] = 2
        bundle["controller"]["status"]["readyReplicas"] = 2
        pods = bundle["controlPods"]["items"]
        second = copy.deepcopy(pods[0])
        second["metadata"]["uid"] = "pod-controller-second"
        pods.insert(1, second)
        self.write_receipt()
        result = self.qualify("--stable")
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
        self.assertEqual(self.record(self.qualification)["status"], "native-verified")

        second["metadata"]["labels"]["controller-revision-hash"] = "old-revision"
        self.write_restricted_receipt()
        result = self.qualify("--stable")
        self.assertEqual((result.returncode, result.stderr), (1, "old controller revision\n"))

        pods[1] = copy.deepcopy(pods[0])

        def duplicate_projected_pod(_, receipt):
            pods = receipt["clusters"]["hpldb"]["readback"]["controlPods"]["items"]
            pods[1] = copy.deepcopy(pods[0])

        self.change_projection(duplicate_projected_pod)
        candidate = str(self.restricted / "candidate.json")
        evidence = str(self.restricted / "native.json")
        projected_candidate = self.root / "candidate.json"
        projected_receipt = self.root / "native-projection.json"
        package = self.root / "stable"
        approval = self.root / "reviewed-hashes.json"
        public_candidate = str(self.qualification / "candidate.json")
        public_receipt = self.qualification / "native-projection.json"
        approval.write_text(json.dumps({
            "restricted_evidence_sha256": raw_sha256(Path(evidence).read_bytes()),
            "projection_sha256": raw_sha256(public_receipt.read_bytes()),
        }))
        error = "stable qualification requires distinct, non-empty pod UIDs"
        for result in (
            self.qualify("--stable"),
            self.run_tool(
                "upgrade_evidence.py", "project", "--candidate", candidate, "--evidence", evidence,
                "--candidate-output", str(projected_candidate), "--evidence-output", str(projected_receipt),
            ),
            self.run_tool(
                "upgrade_evidence.py", "qualify", "--public", "--approval-file", str(approval),
                "--candidate", public_candidate, "--evidence", str(public_receipt),
            ),
            self.run_tool(
                "promote_chart.py", "--version", "0.6.0", "--output", str(package),
                "--candidate", candidate, "--receipt", evidence,
            ),
            self.run_tool(
                "promote_chart.py", "--version", "0.6.0", "--output", str(package),
                "--candidate", public_candidate, "--receipt", str(public_receipt),
            ),
        ):
            self.assertEqual((result.returncode, result.stdout, result.stderr), (1, "", error + "\n"))
        for output in (projected_candidate, projected_receipt, package):
            self.assertFalse(output.exists())
        with self.assertRaisesRegex(ValueError, "complete stable contract") as rejected:
            self.record(self.qualification)
        self.assertEqual(str(rejected.exception.__cause__), error)

    def test_numeric_package_revisions_are_accepted_and_preserved_verbatim(self):
        candidate_tag = "v0.6.0-rc.6.one.7.4.2"
        self.stable_assets(candidate_tag[1:], provider="7.4.2-1")
        record = self.record(self.qualification)
        self.assertEqual(record["openNebulaVersion"], "7.4.2-1")
        self.assertEqual(record["discoveryRef"], "7.4.2-1-csi.0.6.0")
        result = self.qualify("--stable")
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)

        for malformed in ("7.4.2-0", "7.4.2-01", "7.4.2-ee", "7.4.2-1-2", "7.4.2+1"):
            with self.subTest(provider=malformed):
                self.set_receipt_provider(malformed)
                rejected = self.qualify("--stable")
                self.assertNotEqual(rejected.returncode, 0)
                self.assertIn("expected exact OpenNebula 7.4 patch", rejected.stderr)
                self.readback["openNebulaVersion"] = malformed
                with self.assertRaisesRegex(ValueError, "expected exact OpenNebula patch"):
                    self.record(self.qualification)
