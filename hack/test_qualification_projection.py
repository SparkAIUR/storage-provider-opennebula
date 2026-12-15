"""Public-safe qualification evidence: projection, allowlist, and workflow outputs.

Oracle: the restricted fixture carries DUMMY-SECRET markers in every field class
that must stay in operator custody (HelmRelease values, condition messages,
unrelated ControllerRevisions, workload env, pod/node names, UIDs, revision
hashes, quarantine volumes, commands, URIs, operator identity, mirror hosts).
No marker may reach a workflow input, artifact or release asset, and every
relationship check the stable validator performs must still reject tampering.
"""

import copy
import datetime as dt
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

import qualification_projection as qp
import test_release_compatibility as compat
from evidence_input import EvidenceError

HACK = Path(__file__).resolve().parent
ROOT = HACK.parent
MARKER = "dummy-secret"


def canonical_sha256(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def leaks(data):
    return MARKER in (data if isinstance(data, str) else data.decode()).lower()


def ambiguous_inputs(candidate, receipt):
    yield (
        '{"sourceCommit":"DUMMY-SECRET-shadowed",' + candidate.lstrip()[1:],
        receipt,
        "duplicate JSON member",
    )
    yield (
        candidate,
        receipt.replace('"capturedAt":', '"capturedAt":"DUMMY-SECRET-shadowed","capturedAt":', 1),
        "duplicate JSON member",
    )
    for invalid in ("NaN", "Infinity", "-Infinity", "1e999"):
        yield (
            candidate,
            receipt.replace('"disposableVolumesOnly":true', '"disposableVolumesOnly":' + invalid, 1),
            "non-finite JSON number",
        )


class RestrictedFixture:
    """Valid restricted receipt/candidate with secrets in every restricted field class."""

    setUp = compat.ReleaseCompatibilityTest.setUp
    write_chart = compat.ReleaseCompatibilityTest.write_chart
    stable_assets = compat.ReleaseCompatibilityTest.stable_assets
    write_projection = compat.ReleaseCompatibilityTest.write_projection

    def write_receipt(self):
        pass  # stable_assets calls this; restricted bytes are written by restricted()

    def build_restricted(self, source_commit=None, source_tree=None, version="0.6.0-rc.1.one.7.4.2"):
        self.stable_assets(version, provider="7.4.2")
        candidate, receipt = self.candidate, self.receipt
        if source_commit:
            candidate["sourceCommit"] = receipt["sourceCommit"] = source_commit
            candidate["sourceTree"] = receipt["sourceTree"] = source_tree
        driver = candidate["images"]["opennebula-csi"]
        candidate["resolvedImageDigests"] = {driver: ["sha256:" + "e" * 64]}
        receipt["approval"] = {
            "operator": "DUMMY-SECRET-operator@example.invalid",
            "changeReference": "DUMMY-SECRET-CHG-0001",
        }
        for cluster, result in receipt["clusters"].items():
            uid = f"dummy-secret-uid-{cluster}"
            candidate["clusterUIDs"][cluster] = uid
            candidate["quarantineExceptions"][cluster] = [f"dummy-secret-volume-{cluster}"]
            bundle = result["readback"]
            bundle["clusterUID"] = uid
            bundle["quarantineExceptions"] = [f"dummy-secret-volume-{cluster}"]
            bundle["daemonset"]["metadata"]["uid"] = f"dummy-secret-ds-{cluster}"
            bundle["daemonset"]["spec"]["template"] = {
                "spec": {"containers": [{"name": "opennebula-csi", "env": [{"name": "ONE_PASSWORD", "value": "DUMMY-SECRET-env"}]}]}
            }
            bundle["revisions"]["items"].append(
                {
                    "metadata": {"name": "coredns-dummy-secret-7f9", "ownerReferences": [{"uid": "dummy-secret-coredns", "controller": True}]},
                    "data": {"spec": {"template": {"spec": {"containers": [{"env": [{"value": "DUMMY-SECRET-unrelated"}]}]}}}},
                }
            )
            for revision in bundle["revisions"]["items"][:-1]:
                revision["metadata"]["ownerReferences"][0]["uid"] = f"dummy-secret-ds-{cluster}"
                revision["data"] = {"spec": {"template": {"metadata": {"annotations": {"x": "DUMMY-SECRET-revision-data"}}}}}
            bundle["helmRelease"]["spec"] = {"values": {"credentials": {"password": "DUMMY-SECRET-helm-values"}}}
            bundle["helmRelease"]["status"]["conditions"][0]["message"] = "DUMMY-SECRET-condition"
            bundle["kustomization"] = copy.deepcopy(bundle["kustomization"])
            bundle["kustomization"]["status"]["lastAttemptedRevision"] = "main@sha1:dummy-secret"
            for workload in ("controller", "inventory"):
                bundle[workload]["spec"]["template"]["spec"]["containers"][0]["env"] = [{"name": "TOKEN", "value": "DUMMY-SECRET-workload-env"}]
                bundle[workload]["metadata"]["annotations"] = {"note": "DUMMY-SECRET-annotation"}
            pods = bundle["nodePods"]["items"] + bundle["controlPods"]["items"]
            for index, pod in enumerate(pods):
                pod["metadata"]["name"] = f"dummy-secret-pod-{index}"
                pod["metadata"]["uid"] = f"dummy-secret-{cluster}-pod-uid-{index}"
                pod["metadata"]["labels"]["controller-revision-hash"] = "dummy-secret-rev"
                pod["spec"]["volumes"] = [{"secret": {"secretName": "dummy-secret-volume"}}]
                pod["status"]["podIP"] = "dummy-secret-10.0.0.1"
                pod["status"]["conditions"][0]["message"] = "DUMMY-SECRET-pod-condition"
                pod["status"]["conditions"].append({"type": "ContainersReady", "status": "True"})
                for status in pod["status"]["containerStatuses"]:
                    status["imageID"] = "docker-pullable://dummy-secret-mirror.internal:5000/" + status["imageID"]
            for index, pod in enumerate(bundle["nodePods"]["items"]):
                pod["spec"]["nodeName"] = f"dummy-secret-node-{index}"
                pod["metadata"]["ownerReferences"][0]["uid"] = f"dummy-secret-ds-{cluster}"
            for index, pod in enumerate(bundle["controlPods"]["items"]):
                pod["spec"]["nodeName"] = f"dummy-secret-node-{index}"
            bundle["controller"]["status"]["updateRevision"] = "dummy-secret-rev"
            bundle["revisions"]["items"][0]["metadata"]["name"] = "opennebula-csi-node-dummy-secret-rev"
            for gate_name, gate in result["tests"].items():
                identity = f"{cluster}/{gate_name}"
                gate["commands"] = [f'printf "%s\\n" "DUMMY-SECRET {identity}"', "onevm show 42"]
                gate["artifactURI"] = f"s3://dummy-secret-bucket/receipts/{identity}%20proof"
                gate["backendReceiptsSHA256"] = hashlib.sha256(
                    f"fixture-backend-receipt:{identity}".encode("utf-8")
                ).hexdigest()
            result["operatorNotes"] = "DUMMY-SECRET-notes"
        for cluster in candidate["nodeRevisions"]:
            candidate["nodeRevisions"][cluster] = "dummy-secret-rev"
        candidate["operatorNotes"] = "DUMMY-SECRET-candidate-notes"
        self.write_restricted(candidate, receipt)
        return candidate, receipt

    def write_restricted(self, candidate, receipt):
        binding = canonical_sha256(candidate)
        receipt["candidateSHA256"] = binding
        for result in receipt["clusters"].values():
            result["readback"]["candidateSHA256"] = binding
        self.receipt_bytes = (json.dumps(receipt, indent=1) + "\n").encode()
        (self.restricted / "native.json").write_bytes(self.receipt_bytes)
        (self.restricted / "candidate.json").write_text(json.dumps(candidate))

    def cli(self, *arguments):
        return subprocess.run(
            [sys.executable, str(HACK / "upgrade_evidence.py"), *arguments],
            capture_output=True,
            text=True,
        )

    def check_ordinary_readback(self, candidate, bundle):
        candidate = dict(candidate, chartVersion="0.6.0-rc.4")
        candidate_path = self.restricted / "ordinary-candidate.json"
        candidate_path.write_text(json.dumps(candidate))
        observation = copy.deepcopy(bundle)
        observation["capturedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
        observation["candidateSHA256"] = canonical_sha256(candidate)
        observation["helmRelease"]["status"]["lastAttemptedRevision"] = candidate["chartVersion"]
        readback = self.restricted / "readback.json"
        readback.write_text(json.dumps(observation))
        return self.cli("check", "--candidate", str(candidate_path), "--evidence", str(readback))

    def project_files(self, out):
        out.mkdir(exist_ok=True)
        result = self.project_command(out / "candidate.json", out / "native-projection.json")
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def project_command(self, candidate_output, evidence_output):
        return self.cli(
            "project",
            "--candidate", str(self.restricted / "candidate.json"),
            "--evidence", str(self.restricted / "native.json"),
            "--candidate-output", str(candidate_output),
            "--evidence-output", str(evidence_output),
        )


class ProjectionTest(RestrictedFixture, unittest.TestCase):
    def setUp(self):
        compat.ReleaseCompatibilityTest.setUp(self)
        self.restricted_candidate, self.restricted_receipt = self.build_restricted()
        self.approval = self.project_files(self.root / "public")
        self.restricted_hash = self.approval["restricted_evidence_sha256"]
        self.public = self.root / "public"
        self.candidate_p = json.loads((self.public / "candidate.json").read_text())
        self.receipt_p = json.loads((self.public / "native-projection.json").read_text())

    def test_archive_pin_survives_inline_projection_and_summary(self):
        digest = self.restricted_candidate["chartArchiveSHA256"]
        self.assertEqual(self.candidate_p["chartArchiveSHA256"], digest)
        summary = qp.summary((self.public / "native-projection.json").read_bytes(),
                             (self.public / "candidate.json").read_bytes(), "42")
        self.assertEqual(summary["chartArchiveSHA256"], digest)
        del self.restricted_candidate["chartArchiveSHA256"]
        self.write_restricted(self.restricted_candidate, self.restricted_receipt)
        with self.assertRaisesRegex(EvidenceError, "chartArchiveSHA256"):
            qp.project(self.receipt_bytes, self.restricted_candidate)

    def write_test_approval(self, receipt):
        path = self.root / "reviewed-hashes.json"
        path.write_text(json.dumps({
            "restricted_evidence_sha256": self.restricted_hash,
            "projection_sha256": hashlib.sha256(receipt.read_bytes()).hexdigest(),
        }))
        return path

    def qualify_public(self, candidate=None, receipt=None):
        c, r = self.root / "c.json", self.root / "r.json"
        c.write_text(json.dumps(self.candidate_p if candidate is None else candidate))
        r.write_text(json.dumps(self.receipt_p if receipt is None else receipt))
        return self.cli(
            "qualify", "--public", "--candidate", str(c), "--evidence", str(r),
            "--approval-file", str(self.write_test_approval(r)),
        )

    def test_restricted_fixture_is_valid_and_contains_markers(self):
        result = self.cli(
            "qualify", "--stable",
            "--candidate", str(self.restricted / "candidate.json"),
            "--evidence", str(self.restricted / "native.json"),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(leaks(self.receipt_bytes))

    def test_native_candidate_requires_rc_version_in_both_receipt_forms(self):
        for version in ("0.6.0", "0.6.0-rc.1", "0.6.0-rc.3", "0.6.0-rc.4", "0.6.0-rc.1.one.7.4.2"):
            with self.subTest(version=version):
                restricted_candidate, restricted_receipt, public_candidate, public_receipt = copy.deepcopy((
                    self.restricted_candidate, self.restricted_receipt, self.candidate_p, self.receipt_p,
                ))
                for candidate, receipt in ((restricted_candidate, restricted_receipt), (public_candidate, public_receipt)):
                    candidate["chartVersion"] = version
                    for cluster in receipt["clusters"].values():
                        cluster["readback"]["helmRelease"]["status"]["lastAttemptedRevision"] = version
                self.write_restricted(restricted_candidate, restricted_receipt)
                public_candidate["restrictedCandidateSHA256"] = canonical_sha256(restricted_candidate)
                public_receipt["restrictedCandidateSHA256"] = public_candidate["restrictedCandidateSHA256"]
                public_receipt["candidateSHA256"] = canonical_sha256(public_candidate)
                for cluster in public_receipt["clusters"].values():
                    cluster["readback"]["candidateSHA256"] = public_receipt["candidateSHA256"]
                for result in (
                    self.cli(
                        "qualify", "--stable",
                        "--candidate", str(self.restricted / "candidate.json"),
                        "--evidence", str(self.restricted / "native.json"),
                    ),
                    self.qualify_public(public_candidate, public_receipt),
                ):
                    if version == "0.6.0":
                        self.assertNotEqual(result.returncode, 0, result.stderr)
                        self.assertIn("release candidate version", result.stderr)
                    elif version in ("0.6.0-rc.1", "0.6.0-rc.4"):
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("native provider patch differs from the candidate target", result.stderr)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)

    def test_hplzdev_cannot_join_or_replace_a_stable_target(self):
        for substitute in (False, True):
            with self.subTest(substitute=substitute):
                candidate = copy.deepcopy(self.restricted_candidate)
                receipt = copy.deepcopy(self.restricted_receipt)
                for key in ("clusterUIDs", "nodeRevisions", "quarantineExceptions"):
                    candidate[key]["hplzdev"] = candidate[key]["hpldb"]
                receipt["clusters"]["hplzdev"] = copy.deepcopy(receipt["clusters"]["hpldb"])
                receipt["clusters"]["hplzdev"]["readback"]["cluster"] = "hplzdev"
                if substitute:
                    del receipt["clusters"]["hpldb"]
                self.write_restricted(candidate, receipt)
                result = self.cli(
                    "qualify", "--stable",
                    "--candidate", str(self.restricted / "candidate.json"),
                    "--evidence", str(self.restricted / "native.json"),
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("stable qualification target set differs", result.stderr)

    def test_stable_node_pods_require_the_chart_driver_registrar_and_liveness_probe(self):
        for missing in ("opennebula-csi", "csi-node-driver-registrar", "liveness-probe"):
            with self.subTest(missing=missing):
                restricted = copy.deepcopy(self.restricted_receipt)
                projected = copy.deepcopy(self.receipt_p)
                for receipt in (restricted, projected):
                    node_pods = receipt["clusters"]["hpldb"]["readback"]["nodePods"]["items"]
                    for pod in node_pods:
                        pod["spec"]["containers"] = [c for c in pod["spec"]["containers"] if c["name"] != missing]
                        pod["status"]["containerStatuses"] = [c for c in pod["status"]["containerStatuses"] if c["name"] != missing]
                self.write_restricted(self.restricted_candidate, restricted)
                for result in (
                    self.cli(
                        "qualify", "--stable",
                        "--candidate", str(self.restricted / "candidate.json"),
                        "--evidence", str(self.restricted / "native.json"),
                    ),
                    self.qualify_public(receipt=projected),
                ):
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("required node containers missing from pod", result.stderr)

    def test_stable_control_workloads_require_chart_containers(self):
        for workload, index, missing in (
            ("controller", 0, "csi-attacher"),
            ("inventory", 1, "inventory-controller"),
        ):
            with self.subTest(workload=workload):
                restricted = copy.deepcopy(self.restricted_receipt)
                projected = copy.deepcopy(self.receipt_p)
                for receipt in (restricted, projected):
                    bundle = receipt["clusters"]["hpldb"]["readback"]
                    pod = bundle["controlPods"]["items"][index]
                    template = bundle[workload]["spec"]["template"]["spec"]["containers"]
                    declared = pod["spec"]["containers"]
                    statuses = pod["status"]["containerStatuses"]
                    if workload == "inventory":
                        pin = receipt["images"]["opennebula-csi"]
                        for containers in (template, declared):
                            containers[:] = [{"name": "opennebula-csi", "image": pin}]
                        statuses[:] = [{"name": "opennebula-csi", "imageID": pin, "ready": True}]
                    else:
                        for containers in (template, declared, statuses):
                            containers[:] = [c for c in containers if c["name"] != missing]
                self.write_restricted(self.restricted_candidate, restricted)
                results = (
                    self.cli(
                        "qualify", "--stable",
                        "--candidate", str(self.restricted / "candidate.json"),
                        "--evidence", str(self.restricted / "native.json"),
                    ),
                    self.qualify_public(receipt=projected),
                )
                for result in results:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(f"required {workload} containers missing", result.stderr)

    def test_restricted_qualify_requires_absolute_artifact_locators(self):
        candidate = self.restricted / "candidate.json"
        receipt_path = self.restricted / "native.json"
        for uri, accepted in (
            ("fixture:NOT-NATIVE", True),
            ("fixture:/receipts/42", True),
            ("file:/custody/attach.json", True),
            ("file:///custody/run-42/attach.json", True),
            ("FiLe:///custody/run%2042/attach.json", True),
            ("file://LOCALHOST/custody/run-42/attach.json", True),
            ("https://artifacts.example.invalid", True),
            ("HtTp://artifacts.example.invalid/receipts/42", True),
            ("https://192.0.2.42:0/receipts/42", True),
            ("https://[2001:db8::42]:65535/receipts/42", True),
            ("s3://bucket/key", True),
            ("s3://artifacts.example.invalid/receipts/run%2042", True),
            ("https://artifacts.example.invalid/%C3%a9?proof=a%2fb#part%20one", True),
            ("pending", False),
            ("awaiting upload", False),
            ("fixture:?receipt=123", False),
            ("file:/", False),
            ("file://", False),
            ("file:///", False),
            ("file:attach.json", False),
            ("file://localhost", False),
            ("file://localhost/", False),
            ("file://localhost:80/custody/attach.json", False),
            ("file://user@localhost/custody/attach.json", False),
            ("file://host", False),
            ("file://host/custody/attach.json", False),
            ("file://host:80/x", False),
            ("file://./attach.json", False),
            ("file:///custody/run%ZZ/attach.json", False),
            ("file://:80/custody/run-42/attach.json", False),
            ("s3:///receipts/42", False),
            ("1fixture:receipt", False),
            ("https://artifacts.example.invalid/run 42", False),
            ("https://[invalid]/DUMMY-SECRET-artifact", False),
            ("https://[::1/x", False),
            ("https://[2001:::42]/x", False),
            ("https://[192.0.2.42]/x", False),
            ("https://2001:db8::42/x", False),
            ("https://[::1]example.invalid/x", False),
            ("https://artifacts.example.invalid:abc/receipts/42", False),
            ("https://artifacts.example.invalid:/receipts/42", False),
            ("https://artifacts.example.invalid:65536/receipts/42", False),
            ("https://user:pw@host/x", False),
            ("https:///receipts/42", False),
            ("https:/artifacts.example.invalid/receipts/42", False),
            ("HTTP:/artifacts.example.invalid/receipts/42", False),
            ("HtTpS:artifacts.example.invalid/receipts/42", False),
            ("https://artifacts.example.invalid/receipts/[42]", False),
            ("https://artifacts.example.invalid/receipts/42#one#two", False),
            ("s3://artifacts.example.invalid/receipts/run%ZZ", False),
            ("fixture:receipt%2", False),
            ("fixture:receipt?proof=%#part", False),
            ("fixture:receipt^42", False),
            ("fixture:reçu", False),
        ):
            with self.subTest(uri=uri):
                receipt = copy.deepcopy(self.restricted_receipt)
                receipt["clusters"]["hpldb"]["tests"]["createDelete"]["artifactURI"] = uri
                self.write_restricted(self.restricted_candidate, receipt)
                result = self.cli("qualify", "--stable", "--candidate", str(candidate), "--evidence", str(receipt_path))
                if accepted:
                    self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
                else:
                    self.assertEqual(result.returncode, 1)
                    self.assertEqual(result.stdout, "")
                    self.assertEqual(result.stderr, "missing or invalid captured native test evidence: createDelete\n")

    def test_projection_refuses_terminating_flux_objects_in_restricted_readback(self):
        outputs = self.root / "refused-candidate.json", self.root / "refused-projection.json"
        for kind in ("helmRelease", "kustomization"):
            with self.subTest(kind=kind):
                candidate, receipt = copy.deepcopy((self.restricted_candidate, self.restricted_receipt))
                receipt["clusters"]["hpldb"]["readback"][kind]["metadata"]["deletionTimestamp"] = "2026-10-20T03:18:00Z"
                self.write_restricted(candidate, receipt)
                result = self.project_command(*outputs)
                self.assertEqual((result.returncode, result.stdout), (1, ""))
                self.assertIn("Flux objects not Ready at current generation", result.stderr)
                self.assertFalse(any(path.exists() for path in outputs))

    def test_projection_refuses_terminating_csi_workload_evidence(self):
        outputs = self.root / "refused-candidate.json", self.root / "refused-projection.json"
        for path, name in (
            (("daemonset",), "node DaemonSet"),
            (("controller",), "controller workload"),
            (("inventory",), "inventory workload"),
            (("revisions", "items", 0), "node ControllerRevision"),
            (None, "controller ControllerRevision"),
            (("replicaSets", "items", 0), "control Pod's owning ReplicaSet"),
        ):
            with self.subTest(name=name):
                candidate, receipt = copy.deepcopy((self.restricted_candidate, self.restricted_receipt))
                resource = receipt["clusters"]["hpldb"]["readback"]
                if name == "control Pod's owning ReplicaSet":
                    inventory_uid = resource["inventory"]["metadata"]["uid"]
                    resource["replicaSets"]["items"] = [{"metadata": {
                        "uid": "fixture-owning-rs",
                        "ownerReferences": [{"uid": inventory_uid, "controller": True}],
                    }}]
                    resource["controlPods"]["items"][1]["metadata"]["ownerReferences"] = [
                        {"uid": "fixture-owning-rs", "controller": True},
                    ]
                if path is None:
                    revision = {"metadata": {
                        "name": resource["controller"]["status"]["updateRevision"],
                        "ownerReferences": [{"uid": resource["controller"]["metadata"]["uid"], "controller": True}],
                    }}
                    resource["revisions"]["items"].append(revision)
                    resource = revision
                else:
                    for component in path:
                        resource = resource[component]
                resource["metadata"]["deletionTimestamp"] = "2026-10-20T03:18:00Z"
                self.write_restricted(candidate, receipt)
                result = self.project_command(*outputs)
                self.assertEqual((result.returncode, result.stdout), (1, ""))
                self.assertIn(f"{name} is terminating", result.stderr)
                self.assertFalse(any(path.exists() for path in outputs))

    def test_restricted_qualification_requires_recorded_quarantine_lists(self):
        missing = object()
        inventory = ["dummy-secret-volume-hpldb"]
        refused = (1, "", "recorded quarantine inventories are required\n")
        c_out, r_out = self.root / "new-candidate.json", self.root / "new-projection.json"
        for recorded, readback in (
            (None, None), (missing, inventory), (inventory, missing),
            (inventory, None), (None, inventory), ({}, {}), ("pending", "pending"), ([], []),
        ):
            with self.subTest(recorded=recorded, readback=readback):
                candidate, receipt = copy.deepcopy((self.restricted_candidate, self.restricted_receipt))
                for record, key, value in (
                    (candidate["quarantineExceptions"], "hpldb", recorded),
                    (receipt["clusters"]["hpldb"]["readback"], "quarantineExceptions", readback),
                ):
                    if value is missing:
                        del record[key]
                    else:
                        record[key] = value
                self.write_restricted(candidate, receipt)
                for scope in ((), ("--stable",)):
                    result = self.cli(
                        "qualify", *scope, "--candidate", str(self.restricted / "candidate.json"),
                        "--evidence", str(self.restricted / "native.json"),
                    )
                    if recorded == readback == []:
                        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
                    else:
                        self.assertEqual((result.returncode, result.stdout, result.stderr), refused)
                result = self.project_command(c_out, r_out)
                if recorded == readback == []:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertTrue(c_out.is_file() and r_out.is_file())
                else:
                    self.assertEqual((result.returncode, result.stdout, result.stderr), refused)
                    self.assertFalse(c_out.exists() or r_out.exists())

    def test_stable_admission_requires_a_pin_for_the_disabled_snapshotter(self):
        candidate = copy.deepcopy(self.restricted_candidate)
        receipt = copy.deepcopy(self.restricted_receipt)
        for record in (candidate, receipt):
            del record["images"]["csi-snapshotter"]
        self.write_restricted(candidate, receipt)
        flags = ("--candidate", str(self.restricted / "candidate.json"),
                 "--evidence", str(self.restricted / "native.json"))
        result = self.cli("qualify", *flags)
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)

        c_out, r_out = self.root / "new-candidate.json", self.root / "new-projection.json"
        candidate, receipt = copy.deepcopy((self.candidate_p, self.receipt_p))
        for record in (candidate, receipt):
            del record["images"]["csi-snapshotter"]
        receipt["candidateSHA256"] = canonical_sha256(candidate)
        for cluster in receipt["clusters"].values():
            cluster["readback"]["candidateSHA256"] = receipt["candidateSHA256"]
        for result in (
            self.cli("qualify", "--stable", *flags),
            self.project_command(c_out, r_out),
            self.qualify_public(candidate, receipt),
            self.cli("summary", "--candidate", str(self.root / "c.json"),
                     "--evidence", str(self.root / "r.json"), "--qualification-run", "4242"),
        ):
            self.assertEqual((result.returncode, result.stdout, result.stderr),
                             (1, "", "candidate is missing packaged image pins\n"))
        self.assertFalse(c_out.exists() or r_out.exists())

    def test_projection_is_deterministic_bound_and_free_of_restricted_values(self):
        self.assertEqual(self.restricted_hash, hashlib.sha256(self.receipt_bytes).hexdigest())
        self.assertEqual(self.receipt_p["restrictedEvidenceSHA256"], self.restricted_hash)
        self.assertEqual(
            self.receipt_p["restrictedCandidateSHA256"],
            self.restricted_receipt["candidateSHA256"],
        )
        for name in ("candidate.json", "native-projection.json"):
            self.assertFalse(leaks((self.public / name).read_bytes()), name)
        for cluster, restricted in self.restricted_receipt["clusters"].items():
            projected_gates = self.receipt_p["clusters"][cluster]["tests"]
            self.assertEqual(projected_gates.keys(), restricted["tests"].keys())
            for gate, evidence in restricted["tests"].items():
                with self.subTest(cluster=cluster, gate=gate):
                    commands = json.dumps(evidence["commands"], sort_keys=True, separators=(",", ":"))
                    projected = projected_gates[gate]
                    self.assertEqual(projected["commandsSHA256"], hashlib.sha256(commands.encode("utf-8")).hexdigest())
                    self.assertEqual(
                        projected["artifactURISHA256"],
                        hashlib.sha256(evidence["artifactURI"].encode("utf-8")).hexdigest(),
                    )
                    self.assertEqual(projected["backendReceiptsSHA256"], evidence["backendReceiptsSHA256"])
        again = self.root / "again"
        self.project_files(again)
        for name in ("candidate.json", "native-projection.json"):
            self.assertEqual((again / name).read_bytes(), (self.public / name).read_bytes())
        self.assertEqual(
            self.approval["projection_sha256"],
            hashlib.sha256((self.public / "native-projection.json").read_bytes()).hexdigest(),
        )
        # Exact OCI pins and the provider patch survive unchanged.
        self.assertEqual(self.candidate_p["images"], self.restricted_candidate["images"])
        self.assertEqual(self.receipt_p["providerVersion"], "7.4.2")
        hpldb = self.receipt_p["clusters"]["hpldb"]["readback"]
        self.assertEqual(len(hpldb["revisions"]["items"]), 1)
        self.assertNotIn("spec", hpldb["helmRelease"])
        nodes = hpldb["nodePods"]["items"]
        self.assertEqual([pod["spec"]["nodeName"] for pod in nodes], ["node-1", "node-2", "node-3"])
        for pod in hpldb["controlPods"]["items"]:
            self.assertNotIn("nodeName", pod["spec"])
        for pod in nodes + hpldb["controlPods"]["items"]:
            self.assertEqual(pod["status"]["conditions"], [{"type": "Ready", "status": "True"}])

    def test_projection_omits_unused_pins_and_unobserved_platform_digests(self):
        candidate, receipt = copy.deepcopy((self.restricted_candidate, self.restricted_receipt))
        required_pins = dict(candidate["images"])
        driver = required_pins["opennebula-csi"]
        diagnostic = "dummy-secret-registry.internal/diagnostic@sha256:" + "a" * 64
        diagnostic_platform = "sha256:" + "b" * 64
        observed_driver = "sha256:" + "e" * 64
        unused_driver = "sha256:" + "f" * 64
        candidate["images"]["diagnostic"] = diagnostic
        receipt["images"] = dict(candidate["images"])
        candidate["resolvedImageDigests"] = {
            driver: [observed_driver, unused_driver],
            diagnostic: [diagnostic_platform],
        }
        node = receipt["clusters"]["hpldb"]["readback"]["nodePods"]["items"][0]
        driver_status = next(status for status in node["status"]["containerStatuses"]
                             if status["name"] == "opennebula-csi")
        driver_status["imageID"] = driver.rsplit("@", 1)[0] + "@" + observed_driver
        self.write_restricted(candidate, receipt)
        restricted_path = self.restricted / "native.json"
        original = restricted_path.read_bytes()
        original_candidate = (self.restricted / "candidate.json").read_bytes()
        approved = self.project_files(self.root / "filtered")
        projected_candidate = self.root / "filtered/candidate.json"
        projected_evidence = self.root / "filtered/native-projection.json"
        public_candidate = json.loads(projected_candidate.read_bytes())
        public_evidence = json.loads(projected_evidence.read_bytes())
        self.assertEqual(public_candidate["images"], required_pins)
        self.assertEqual(public_evidence["images"], required_pins)
        self.assertIn("csi-snapshotter", public_candidate["images"])
        self.assertEqual(public_candidate["resolvedImageDigests"], {driver: [observed_driver]})
        self.assertEqual(restricted_path.read_bytes(), original)
        self.assertEqual((self.restricted / "candidate.json").read_bytes(), original_candidate)
        self.assertEqual(approved["restricted_evidence_sha256"], hashlib.sha256(original).hexdigest())
        restricted_candidate_hash = hashlib.sha256(
            json.dumps(candidate, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        self.assertEqual(public_evidence["restrictedCandidateSHA256"], restricted_candidate_hash)
        summary = self.cli(
            "summary", "--qualification-run", "4242", "--candidate", str(projected_candidate),
            "--evidence", str(projected_evidence),
        )
        self.assertEqual(summary.returncode, 0, summary.stderr)
        self.assertEqual(json.loads(summary.stdout)["images"], required_pins)

        self.restricted_hash = approved["restricted_evidence_sha256"]
        for extra_pin in (True, False):
            with self.subTest(extra_pin=extra_pin):
                forged_candidate, forged_evidence = copy.deepcopy((public_candidate, public_evidence))
                if extra_pin:
                    forged_candidate["images"]["diagnostic"] = diagnostic
                    forged_evidence["images"]["diagnostic"] = diagnostic
                    forged_candidate["resolvedImageDigests"][diagnostic] = [diagnostic_platform]
                else:
                    forged_candidate["resolvedImageDigests"][driver].append(unused_driver)
                rebound = canonical_sha256(forged_candidate)
                forged_evidence["candidateSHA256"] = rebound
                for cluster in forged_evidence["clusters"].values():
                    cluster["readback"]["candidateSHA256"] = rebound
                result = self.qualify_public(forged_candidate, forged_evidence)
                self.assertEqual(result.returncode, 1)
                self.assertIn("unused image pins" if extra_pin else "unused platform digests", result.stderr)
                self.assertNotIn(diagnostic, result.stdout + result.stderr)

    def test_only_stable_qualification_requires_distinct_nonempty_pod_uids(self):
        for case in ("missing node UID", "blank inventory UID", "shared node UID", "shared node/control UID"):
            with self.subTest(case=case):
                for public in (False, True):
                    receipt = copy.deepcopy(self.receipt_p if public else self.restricted_receipt)
                    bundle = receipt["clusters"]["hpldb"]["readback"]
                    first, second, *_ = [pod["metadata"] for pod in bundle["nodePods"]["items"]]
                    inventory = bundle["controlPods"]["items"][1]["metadata"]
                    error = "stable qualification requires distinct, non-empty pod UIDs"
                    if case == "missing node UID":
                        del first["uid"]
                    elif case == "blank inventory UID":
                        inventory["uid"] = " "
                    elif case == "shared node UID":
                        second["uid"] = first["uid"]
                    else:
                        inventory["uid"] = first["uid"]
                    if public:
                        result = self.qualify_public(receipt=receipt)
                        if case == "missing node UID":
                            error = "missing field 'uid'"
                        elif case == "blank inventory UID":
                            error = "expected uid alias"
                    else:
                        self.write_restricted(self.restricted_candidate, receipt)
                        self.assert_ordinary_pod_checks(bundle)
                        result = self.cli(
                            "qualify", "--stable",
                            "--candidate", str(self.restricted / "candidate.json"),
                            "--evidence", str(self.restricted / "native.json"),
                        )
                    self.assertEqual(result.returncode, 1, result.stdout)
                    self.assertIn(error, result.stderr)
                    self.assertFalse(leaks(result.stderr))

    def documented_dispatch(self, workspace, ref):
        guide = (ROOT / "docs/release-compatibility.md").read_text()
        blocks = (part.split("```", 1)[0] for part in guide.split("```bash\n")[1:])
        script = next(block for block in blocks if "gh workflow run native-qualification.yaml" in block)
        (workspace / "hack").symlink_to(HACK, target_is_directory=True)
        bin_dir = workspace / "bin"
        bin_dir.mkdir()
        gh = bin_dir / "gh"
        gh.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > dispatch-args\ncat > dispatch-inputs.json\n')
        gh.chmod(0o755)

        def dispatch():
            return subprocess.run(
                ["bash", "-c", script], cwd=workspace, stdin=subprocess.DEVNULL,
                env=dict(os.environ, PATH=f"{bin_dir}{os.pathsep}{os.environ['PATH']}", workflow_ref=ref),
                capture_output=True, text=True,
            )

        return dispatch

    def test_documented_dispatch_sends_only_validated_projection_bytes(self):
        dispatch = self.documented_dispatch(self.root, "qualified-ref")
        args_path = self.root / "dispatch-args"
        dispatch_path = self.root / "dispatch-inputs.json"
        approval_path = self.public / "reviewed-hashes.json"
        approval_path.write_text(json.dumps(self.approval))
        candidate_path = self.public / "candidate.json"
        projection_path = self.public / "native-projection.json"
        candidate_bytes = candidate_path.read_bytes()
        projection_bytes = projection_path.read_bytes()

        for path, data in (
            (projection_path, (self.restricted / "native.json").read_bytes()),
            (projection_path, projection_bytes + b"\n"),
            (approval_path, b"{}"),
            (candidate_path, None),
            (projection_path, None),
            (approval_path, None),
        ):
            with self.subTest(path=path.name, missing=data is None):
                original = path.read_bytes()
                if data is None:
                    path.unlink()
                else:
                    path.write_bytes(data)
                result = dispatch()
                path.write_bytes(original)
                self.assertFalse(args_path.exists())
                self.assertFalse(dispatch_path.exists())
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(leaks(result.stdout + result.stderr))

        result = dispatch()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            args_path.read_text().splitlines(),
            ["workflow", "run", "native-qualification.yaml", "--ref", "qualified-ref", "--json"],
        )
        self.assertEqual(json.loads(dispatch_path.read_text()), {
            "candidate_json": candidate_bytes.decode(),
            "qualification_json": projection_bytes.decode(),
            **self.approval,
        })
        self.assertFalse(leaks(dispatch_path.read_bytes()))

    def test_projection_keeps_only_the_candidate_revision_and_referenced_replica_set(self):
        receipt = copy.deepcopy(self.restricted_receipt)
        bundle = receipt["clusters"]["hpldb"]["readback"]
        daemonset = bundle["daemonset"]["metadata"]
        bundle["revisions"]["items"].append({"metadata": {
            "name": daemonset["name"] + "-dummy-secret-old",
            "deletionTimestamp": "2026-10-20T03:18:00Z",
            "ownerReferences": [{"uid": daemonset["uid"], "controller": True}],
        }})
        inventory = bundle["inventory"]["metadata"]["uid"]
        bundle["replicaSets"]["items"] = [
            {"metadata": {"uid": uid, "ownerReferences": [{"uid": inventory, "controller": True}]}}
            for uid in ("dummy-secret-active", "dummy-secret-historical")
        ]
        bundle["replicaSets"]["items"][1]["metadata"]["deletionTimestamp"] = "2026-10-20T03:18:00Z"
        pod = bundle["controlPods"]["items"][1]
        pod["metadata"]["ownerReferences"] = [{"uid": "dummy-secret-active", "controller": True}]
        owners = [
            bundle["revisions"]["items"][0]["metadata"]["ownerReferences"],
            bundle["nodePods"]["items"][0]["metadata"]["ownerReferences"],
            pod["metadata"]["ownerReferences"],
            bundle["replicaSets"]["items"][0]["metadata"]["ownerReferences"],
        ]
        for refs in owners:
            refs.extend((
                {"uid": "dummy-secret-noncontroller", "controller": False},
                {"uid": "dummy-secret-ordinary-owner"},
            ))
        self.write_restricted(self.restricted_candidate, receipt)
        out = self.root / "current"
        self.restricted_hash = self.project_files(out)["restricted_evidence_sha256"]
        candidate = json.loads((out / "candidate.json").read_bytes())
        projected = json.loads((out / "native-projection.json").read_bytes())
        readback = projected["clusters"]["hpldb"]["readback"]
        revisions = readback["revisions"]["items"]
        (revision,) = revisions
        self.assertEqual(
            revision["metadata"]["name"],
            readback["daemonset"]["metadata"]["name"] + "-" + candidate["nodeRevisions"]["hpldb"],
        )
        replica_sets = readback["replicaSets"]["items"]
        (replica_set,) = replica_sets
        (owner,) = readback["controlPods"]["items"][1]["metadata"]["ownerReferences"]
        self.assertEqual(replica_set["metadata"]["uid"], owner["uid"])
        self.assertEqual(
            replica_set["metadata"]["ownerReferences"],
            [{"uid": readback["inventory"]["metadata"]["uid"], "controller": True}],
        )
        for metadata in (
            revision["metadata"], readback["nodePods"]["items"][0]["metadata"],
        ):
            self.assertEqual(
                metadata["ownerReferences"],
                [{"uid": readback["daemonset"]["metadata"]["uid"], "controller": True}],
            )
        result = self.qualify_public(candidate, projected)
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
        revision_label = "controller-revision-hash"
        node_meta = readback["nodePods"]["items"][0]["metadata"]
        controller_meta, inventory_meta = (pod["metadata"] for pod in readback["controlPods"]["items"])
        self.assertEqual(node_meta["labels"][revision_label], candidate["nodeRevisions"]["hpldb"])
        self.assertEqual(controller_meta["labels"][revision_label], readback["controller"]["status"]["updateRevision"])
        self.assertNotIn("labels", inventory_meta)
        inventory_meta["labels"] = {revision_label: "revision-999"}
        result = self.qualify_public(candidate, projected)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unapproved field", result.stderr)
        del inventory_meta["labels"]
        for refs in (
            revision["metadata"]["ownerReferences"],
            readback["nodePods"]["items"][0]["metadata"]["ownerReferences"],
            readback["controlPods"]["items"][1]["metadata"]["ownerReferences"],
            replica_set["metadata"]["ownerReferences"],
        ):
            for invalid_owner in ({"uid": "uid-999", "controller": False}, {"uid": "uid-999"}):
                with self.subTest(invalid_owner=invalid_owner):
                    refs.append(invalid_owner)
                    self.assertNotEqual(self.qualify_public(candidate, projected).returncode, 0)
                    refs.pop()
        for metadata, expected_error in (
            (readback["controlPods"]["items"][1]["metadata"], "control pod owner ambiguous"),
            (replica_set["metadata"], "replicaset owner ambiguous"),
        ):
            refs = metadata["ownerReferences"]
            refs.append({"uid": "uid-999", "controller": True})
            result = self.qualify_public(candidate, projected)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(expected_error, result.stderr)
            refs.pop()
        for items, extra in (
            (revisions, {"metadata": {"name": "name-999-revision-999", "ownerReferences": []}}),
            (replica_sets, {"metadata": {"uid": "uid-999"}}),
        ):
            with self.subTest(extra=extra):
                required = items.pop()
                self.assertNotEqual(self.qualify_public(candidate, projected).returncode, 0)
                items.extend((required, extra))
                self.assertNotEqual(self.qualify_public(candidate, projected).returncode, 0)
                items.pop()

    def assert_ordinary_pod_checks(self, bundle, error=None):
        candidate = str(self.restricted / "candidate.json")
        ordinary = self.check_ordinary_readback(self.restricted_candidate, bundle)
        native = self.cli(
            "qualify", "--candidate", candidate,
            "--evidence", str(self.restricted / "native.json"),
        )
        if error is None:
            self.assertEqual(ordinary.returncode, 0, ordinary.stderr)
            self.assertIs(json.loads(ordinary.stdout)["ready"], True)
            self.assertEqual((native.returncode, native.stdout), (0, "true\n"), native.stderr)
        else:
            for result in (ordinary, native):
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(error, result.stderr)

    def test_ready_condition_is_required_only_for_stable_qualification(self):
        for pod_set, index in (("nodePods", 0), ("controlPods", 0), ("controlPods", 1)):
            for conditions in (
                [], [{"type": "Ready", "status": "False"}],
                [{"type": "Ready", "status": "True"}, {"type": "Ready", "status": "True"}],
            ):
                with self.subTest(pod_set=pod_set, index=index, conditions=conditions):
                    restricted = copy.deepcopy(self.restricted_receipt)
                    projected = copy.deepcopy(self.receipt_p)
                    raw_bundle = restricted["clusters"]["hpldb"]["readback"]
                    for bundle in (raw_bundle, projected["clusters"]["hpldb"]["readback"]):
                        bundle[pod_set]["items"][index]["status"]["conditions"] = conditions
                    self.write_restricted(self.restricted_candidate, restricted)
                    self.assert_ordinary_pod_checks(raw_bundle)
                    results = (
                        self.cli(
                            "qualify", "--stable",
                            "--candidate", str(self.restricted / "candidate.json"),
                            "--evidence", str(self.restricted / "native.json"),
                        ),
                        self.qualify_public(receipt=projected),
                    )
                    for result in results:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("pod Ready condition is not True", result.stderr)

    def test_public_pod_metadata_policy_and_canonical_flux_revision(self):
        readback = self.receipt_p["clusters"]["hpldb"]["readback"]
        inventory_meta = readback["controlPods"]["items"][1]["metadata"]
        self.assertNotIn("labels", inventory_meta)
        cases = (
            (readback["nodePods"]["items"][0]["spec"], "nodeName", None, "missing field 'nodeName'"),
            (readback["controlPods"]["items"][0]["spec"], "nodeName", "node-1", "unapproved field"),
            (inventory_meta, "labels", {"controller-revision-hash": "revision-999"}, "unapproved field"),
            (readback["helmRelease"]["status"], "lastAttemptedRevision", "0.6.0-dev", "expected release candidate version"),
        )
        for target, key, value, message in cases:
            with self.subTest(key=key, value=value):
                original = target.pop(key, None)
                if value is not None:
                    target[key] = value
                result = self.qualify_public()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)
                target.pop(key, None)
                if original is not None:
                    target[key] = original

    def test_termination_policy_depends_on_pod_type_and_qualification_scope(self):
        for workload, pod_list, pod_index in (
            ("node", "nodePods", 0),
            ("controller", "controlPods", 0),
            ("inventory", "controlPods", 1),
        ):
            with self.subTest(workload=workload):
                restricted = copy.deepcopy(self.restricted_receipt)
                projected = copy.deepcopy(self.receipt_p)
                for receipt in (restricted, projected):
                    bundle = receipt["clusters"]["hpldb"]["readback"]
                    bundle[pod_list]["items"][pod_index]["metadata"]["deletionTimestamp"] = "2026-01-02T00:00:00Z"
                self.write_restricted(self.restricted_candidate, restricted)
                self.assert_ordinary_pod_checks(
                    restricted["clusters"]["hpldb"]["readback"],
                    error="node pod terminating" if workload == "node" else None,
                )
                candidate_output = self.root / "rejected-candidate.json"
                evidence_output = self.root / "rejected-projection.json"
                results = (
                    (self.cli(
                        "qualify", "--stable",
                        "--candidate", str(self.restricted / "candidate.json"),
                        "--evidence", str(self.restricted / "native.json"),
                    ), "pod terminating"),
                    (self.project_command(candidate_output, evidence_output), "pod terminating"),
                    (self.qualify_public(receipt=projected), "unapproved field"),
                )
                for result, message in results:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(message, result.stderr)
                self.assertFalse(candidate_output.exists())
                self.assertFalse(evidence_output.exists())

    def test_stable_requires_each_control_workload_to_have_observed_pods(self):
        for index, workload in enumerate(("controller", "inventory")):
            for replicas, message in (
                (0, "workload must have positive replicas"),
                (1, "controller/inventory pod coverage differs"),
            ):
                with self.subTest(workload=workload, replicas=replicas):
                    restricted = copy.deepcopy(self.restricted_receipt)
                    projected = copy.deepcopy(self.receipt_p)
                    raw_bundle = restricted["clusters"]["hpldb"]["readback"]
                    for readback in (raw_bundle, projected["clusters"]["hpldb"]["readback"]):
                        readback[workload]["spec"]["replicas"] = replicas
                        if replicas == 0:
                            readback[workload]["status"].pop("readyReplicas")
                        del readback["controlPods"]["items"][index]
                    self.write_restricted(self.restricted_candidate, restricted)
                    self.assert_ordinary_pod_checks(raw_bundle, error=message if replicas else None)
                    results = (
                        self.cli(
                            "qualify", "--stable",
                            "--candidate", str(self.restricted / "candidate.json"),
                            "--evidence", str(self.restricted / "native.json"),
                        ),
                        self.qualify_public(receipt=projected),
                    )
                    for result in results:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn(message, result.stderr)

    def test_container_identity_is_unambiguous_in_both_receipt_forms(self):
        def with_conflicting_status(bundle):
            statuses = bundle["controlPods"]["items"][0]["status"]["containerStatuses"]
            good = statuses[0]
            repository = good["imageID"].rsplit("@", 1)[0]
            statuses.insert(0, dict(good, imageID=repository + "@sha256:" + "f" * 64))

        def with_duplicate_declaration(bundle):
            containers = bundle["nodePods"]["items"][0]["spec"]["containers"]
            containers.append(containers[0].copy())

        def with_duplicate_template(bundle):
            containers = bundle["inventory"]["spec"]["template"]["spec"]["containers"]
            containers.append(containers[0].copy())

        def with_extra_status(bundle):
            statuses = bundle["controlPods"]["items"][1]["status"]["containerStatuses"]
            controller_statuses = bundle["controlPods"]["items"][0]["status"]["containerStatuses"]
            sidecar = next(status for status in controller_statuses if status["name"] == "csi-provisioner")
            statuses.append(sidecar.copy())

        for mutate, message in (
            (with_conflicting_status, "duplicate container name"),
            (with_duplicate_declaration, "duplicate container name"),
            (with_duplicate_template, "duplicate container name"),
            (with_extra_status, "pod container status coverage differs"),
        ):
            with self.subTest(case=mutate.__name__):
                restricted = copy.deepcopy(self.restricted_receipt)
                projected = copy.deepcopy(self.receipt_p)
                raw_bundle = restricted["clusters"]["hpldb"]["readback"]
                for readback in (raw_bundle, projected["clusters"]["hpldb"]["readback"]):
                    mutate(readback)
                self.write_restricted(self.restricted_candidate, restricted)
                self.assert_ordinary_pod_checks(
                    raw_bundle, error=None if mutate is with_extra_status else message,
                )
                results = (
                    self.cli(
                        "qualify", "--stable",
                        "--candidate", str(self.restricted / "candidate.json"),
                        "--evidence", str(self.restricted / "native.json"),
                    ),
                    self.qualify_public(receipt=projected),
                )
                for result in results:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(message, result.stderr)

    def test_projection_output_is_create_only(self):
        existing = self.root / "existing.json"
        existing.write_bytes(b"original evidence bytes")
        unused = self.root / "unused.json"
        for outputs in ((existing, unused), (unused, existing), (unused, unused)):
            with self.subTest(outputs=outputs):
                result = self.project_command(*outputs)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("refusing to replace", result.stderr)
                self.assertEqual(existing.read_bytes(), b"original evidence bytes")
                self.assertFalse(unused.exists())

    def test_public_qualification_requires_stable_scope_without_stable_flag(self):
        result = self.qualify_public()
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
        partial = dict(self.receipt_p, clusters={"hpldb": self.receipt_p["clusters"]["hpldb"]})
        result = self.qualify_public(receipt=partial)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires all target clusters", result.stderr)

    def test_public_cli_rejects_ambiguous_json(self):
        candidate, receipt = self.root / "candidate.json", self.root / "receipt.json"
        for c, r, message in ambiguous_inputs(
            (self.public / "candidate.json").read_text(),
            (self.public / "native-projection.json").read_text(),
        ):
            with self.subTest(message=message):
                candidate.write_text(c)
                receipt.write_text(r)
                result = self.cli(
                    "qualify", "--public", "--candidate", str(candidate), "--evidence", str(receipt),
                    "--approval-file", str(self.write_test_approval(receipt)),
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)
                self.assertFalse(leaks(result.stdout + result.stderr))

    def test_projection_rejects_duplicate_restricted_members_and_hides_bad_timestamps(self):
        candidate, receipt = self.root / "candidate.json", self.root / "receipt.json"
        restricted = self.restricted / "native.json"
        duplicate = self.receipt_bytes.decode().replace(
            '"capturedAt":', '"capturedAt":"DUMMY-SECRET-shadowed","capturedAt":', 1,
        )
        restricted.write_text(duplicate)
        result = self.project_command(candidate, receipt)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("duplicate JSON member", result.stderr)
        self.assertFalse(leaks(result.stdout + result.stderr))
        for field in ("observationStartedAt", "observationEndedAt", "capturedAt"):
            with self.subTest(field=field):
                document = copy.deepcopy(self.restricted_receipt)
                cluster = document["clusters"]["hpldb"]
                target = cluster["readback"] if field == "capturedAt" else cluster
                target[field] = "DUMMY-SECRET-timestamp"
                restricted.write_text(json.dumps(document))
                result = self.project_command(candidate, receipt)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stderr, "malformed qualification evidence\n")
                self.assertFalse(leaks(result.stdout))
                self.assertFalse(candidate.exists())
                self.assertFalse(receipt.exists())

    def test_projection_keeps_kubernetes_major_minor_and_empty_alias_map(self):
        candidate, receipt = self.restricted_candidate, self.restricted_receipt
        candidate["resolvedImageDigests"] = {}
        receipt["clusters"]["hplsvc"]["readback"]["kubernetesVersion"] = "v1.35.0+k3s1-private"
        receipt["clusters"]["bravo"]["readback"]["kubernetesVersion"] = "v1.35.0-rc.1+build.2"
        self.write_restricted(candidate, receipt)
        out = self.root / "supported"
        approval_file = self.root / "reviewed-hashes.json"
        approval_file.write_text(json.dumps(self.project_files(out)))
        projected_bytes = (out / "native-projection.json").read_bytes()
        self.assertNotIn(b"k3s1-private", projected_bytes)
        self.assertNotIn(b"build.2", projected_bytes)
        projected = json.loads(projected_bytes)
        versions = {name: result["readback"]["kubernetesVersion"] for name, result in projected["clusters"].items()}
        self.assertEqual(versions, {"hpldb": "v1.36", "hplsvc": "v1.35", "bravo": "v1.35"})
        self.assertEqual(json.loads((out / "candidate.json").read_text())["resolvedImageDigests"], {})
        result = self.cli(
            "qualify", "--public", "--candidate", str(out / "candidate.json"),
            "--evidence", str(out / "native-projection.json"),
            "--approval-file", str(approval_file),
        )
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)

    def test_qualification_requires_exact_target_kubernetes_minor_and_version_form(self):
        cases = (
            (False, "v1.360.0", "unexpected Kubernetes minor"),
            (False, "v1.35.2", "unexpected Kubernetes minor"),
            (False, "v1.36", "invalid Kubernetes version"),
            (False, "v1.36.bad", "invalid Kubernetes version"),
            (False, "vv1.36.2", "invalid Kubernetes version"),
            (True, "v1.360", "unexpected Kubernetes minor"),
            (True, "v1.35", "unexpected Kubernetes minor"),
            (True, "v1.36.2+k3s1-private", "expected Kubernetes version"),
        )
        for public, version, message in cases:
            with self.subTest(public=public, version=version):
                receipt = copy.deepcopy(self.receipt_p if public else self.restricted_receipt)
                receipt["clusters"]["hpldb"]["readback"]["kubernetesVersion"] = version
                if public:
                    result = self.qualify_public(receipt=receipt)
                    self.assertNotIn("k3s1-private", result.stderr + result.stdout)
                else:
                    self.write_restricted(self.restricted_candidate, receipt)
                    ordinary_error = None if version in ("v1.36.bad", "vv1.36.2") else "unexpected Kubernetes minor"
                    self.assert_ordinary_pod_checks(
                        receipt["clusters"]["hpldb"]["readback"], error=ordinary_error,
                    )
                    result = self.cli(
                        "qualify", "--stable",
                        "--candidate", str(self.restricted / "candidate.json"),
                        "--evidence", str(self.restricted / "native.json"),
                    )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)

    def realistic_dispatch_fixture(self, replicas, *, snapshotter):
        candidate, receipt = copy.deepcopy((self.restricted_candidate, self.restricted_receipt))
        images = candidate["images"]
        driver = "ghcr.io/sparkaiur/opennebula-csi@sha256:" + "7" * 64
        images.update({"opennebula-csi": driver, "inventory-controller": driver})
        candidate["resolvedImageDigests"] = {driver: ["sha256:" + "e" * 64]}
        node_names = ("opennebula-csi", "csi-node-driver-registrar", "liveness-probe")
        controller_names = ("opennebula-csi", "csi-provisioner", "csi-attacher", "csi-resizer", "liveness-probe")
        if snapshotter:
            controller_names += ("csi-snapshotter",)
        for result in receipt["clusters"].values():
            bundle = result["readback"]
            for pod in bundle["nodePods"]["items"]:
                compat.set_pod_images(pod, images, node_names)
            for pod, workload, names in zip(
                bundle["controlPods"]["items"], ("controller", "inventory"),
                (controller_names, ("inventory-controller",)),
            ):
                compat.set_pod_images(pod, images, names)
                bundle[workload]["spec"]["template"]["spec"]["containers"] = copy.deepcopy(pod["spec"]["containers"])
            bundle["controller"]["spec"]["replicas"] = replicas
            bundle["controller"]["status"]["readyReplicas"] = replicas
            controller = bundle["controlPods"]["items"][0]
            for index in range(1, replicas):
                extra = copy.deepcopy(controller)
                extra["metadata"]["name"] += f"-replica-{index}"
                extra["metadata"]["uid"] += f"-replica-{index}"
                bundle["controlPods"]["items"].insert(index, extra)
            for pod in bundle["nodePods"]["items"] + bundle["controlPods"]["items"]:
                for status in pod["status"]["containerStatuses"]:
                    if images[status["name"]] == driver:
                        status["imageID"] = "ghcr.io/sparkaiur/opennebula-csi@sha256:" + "e" * 64
        self.write_restricted(candidate, receipt)
        workspace = self.root / f"dispatch-{replicas}-snapshotter-{snapshotter}"
        workspace.mkdir()
        out = workspace / "public"
        approval = self.project_files(out)
        (out / "reviewed-hashes.json").write_text(json.dumps(approval))
        payload = {
            "ref": "v0.6.0-rc.1.one.7.4.2",
            "inputs": {
                "candidate_json": (out / "candidate.json").read_text(),
                "qualification_json": (out / "native-projection.json").read_text(),
                **approval,
            },
        }
        clusters = json.loads(payload["inputs"]["qualification_json"])["clusters"]
        for cluster, count in (("hpldb", 3), ("hplsvc", 10), ("bravo", 13)):
            result = clusters[cluster]
            self.assertEqual(len(result["tests"]), 10)
            nodes = result["readback"]["nodePods"]["items"]
            self.assertEqual(len(nodes), count)
            for pod in nodes:
                self.assertEqual(tuple(c["name"] for c in pod["spec"]["containers"]), node_names)
            *controllers, inventory = result["readback"]["controlPods"]["items"]
            self.assertEqual(len(controllers), replicas)
            for controller in controllers:
                self.assertEqual(tuple(c["name"] for c in controller["spec"]["containers"]), controller_names)
            self.assertEqual(tuple(c["name"] for c in inventory["spec"]["containers"]), ("inventory-controller",))
            uids = [pod["metadata"]["uid"] for pod in nodes + controllers + [inventory]]
            self.assertEqual(len(set(uids)), count + replicas + 1)
            for uid in uids:
                self.assertRegex(uid, r"^uid-[1-9][0-9]*$")
        return workspace, payload

    def test_realistic_stable_projection_dispatch_respects_payload_limit(self):
        for replicas, snapshotter, fits in ((1, False, True), (1, True, False), (3, False, False)):
            with self.subTest(replicas=replicas, snapshotter=snapshotter):
                workspace, payload = self.realistic_dispatch_fixture(replicas, snapshotter=snapshotter)
                size = len(json.dumps(payload, separators=(",", ":")))
                dispatch = self.documented_dispatch(workspace, payload["ref"])
                result = dispatch()
                if fits:
                    self.assertLessEqual(size, 65535)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(json.loads((workspace / "dispatch-inputs.json").read_bytes()), payload["inputs"])
                else:
                    self.assertGreater(size, 65535)
                    self.assertEqual(result.returncode, 1)
                    self.assertEqual(result.stderr, "release-workflow blocker: dispatch payload exceeds 65535\n")
                    self.assertFalse((workspace / "dispatch-args").exists())

    def test_only_stable_qualification_requires_updated_inventory_replicas(self):
        restricted = copy.deepcopy(self.restricted_receipt)
        bundle = restricted["clusters"]["hpldb"]["readback"]
        inventory = bundle["inventory"]
        inventory["status"]["updateRevision"] = "dummy-secret-unused-inventory-revision"
        del inventory["spec"]["replicas"]
        uid = "dummy-secret-inventory-replicaset"
        bundle["replicaSets"]["items"].append({"metadata": {
            "uid": uid,
            "ownerReferences": [{"uid": inventory["metadata"]["uid"], "controller": True}],
        }})
        bundle["controlPods"]["items"][1]["metadata"]["ownerReferences"] = [
            {"uid": uid, "controller": True}
        ]
        self.write_restricted(self.restricted_candidate, restricted)
        out = self.root / "inventory-rollout"
        self.restricted_hash = self.project_files(out)["restricted_evidence_sha256"]
        projected_candidate = json.loads((out / "candidate.json").read_bytes())
        projected = json.loads((out / "native-projection.json").read_bytes())
        projected_inventory = projected["clusters"]["hpldb"]["readback"]["inventory"]
        self.assertEqual(projected_inventory["status"]["updatedReplicas"], 1)
        self.assertNotIn("updateRevision", projected_inventory["status"])
        result = self.qualify_public(projected_candidate, projected)
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)

        projected_inventory["status"]["updateRevision"] = "revision-999"
        result = self.qualify_public(projected_candidate, projected)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unapproved field", result.stderr)
        del projected_inventory["status"]["updateRevision"]

        candidate_path = self.restricted / "candidate.json"
        receipt_path = self.restricted / "native.json"
        for updated in (0, None, 2):
            with self.subTest(updated=updated):
                for status in (inventory["status"], projected_inventory["status"]):
                    if updated is None:
                        status.pop("updatedReplicas")
                    else:
                        status["updatedReplicas"] = updated
                self.write_restricted(self.restricted_candidate, restricted)
                ordinary = self.check_ordinary_readback(self.restricted_candidate, bundle)
                self.assertEqual(ordinary.returncode, 0, ordinary.stderr)
                self.assertIs(json.loads(ordinary.stdout)["ready"], True)
                native = self.cli("qualify", "--candidate", str(candidate_path), "--evidence", str(receipt_path))
                self.assertEqual((native.returncode, native.stdout), (0, "true\n"), native.stderr)
                results = (
                    self.cli(
                        "qualify", "--stable",
                        "--candidate", str(candidate_path), "--evidence", str(receipt_path),
                    ),
                    self.qualify_public(projected_candidate, projected),
                )
                for result in results:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("inventory rollout incomplete", result.stderr)

    def test_public_qualify_binds_both_hashes_from_approval_file(self):
        candidate, receipt = self.public / "candidate.json", self.public / "native-projection.json"
        approval_file = self.root / "reviewed-hashes.json"
        flags = (
            "qualify", "--public", "--candidate", str(candidate), "--evidence", str(receipt),
            "--approval-file", str(approval_file),
        )
        approval_file.write_text(json.dumps(self.approval))
        result = self.cli(*flags)
        self.assertEqual((result.returncode, result.stdout), (0, "true\n"), result.stderr)
        result = self.cli(*flags[:-2])
        self.assertEqual((result.returncode, result.stdout, result.stderr),
                         (1, "", "public qualification requires --approval-file\n"))

        for field, error in (
            ("restricted_evidence_sha256", "different restricted evidence"),
            ("projection_sha256", "projection bytes differ from approved SHA-256"),
        ):
            with self.subTest(field=field):
                approval_file.write_text(json.dumps(dict(self.approval, **{field: "0" * 64})))
                result = self.cli(*flags)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(error, result.stderr)
        approval_file.write_text(json.dumps(self.approval))
        receipt.write_bytes(receipt.read_bytes() + b"\n")
        result = self.cli(*flags)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("projection bytes differ from approved SHA-256", result.stderr)

    def test_raw_receipt_never_passes_the_public_path(self):
        result = self.qualify_public(self.restricted_candidate, self.restricted_receipt)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(leaks(result.stderr + result.stdout))
        result = self.qualify_public(self.candidate_p, self.restricted_receipt)
        self.assertNotEqual(result.returncode, 0)
        # And a projection is not a restricted receipt either.
        c, r = self.public / "candidate.json", self.public / "native-projection.json"
        result = self.cli("qualify", "--stable", "--candidate", str(c), "--evidence", str(r))
        self.assertNotEqual(result.returncode, 0)

    def test_unapproved_fields_are_refused_everywhere(self):
        paths = [
            ("receipt", ["approval"]),
            ("receipt", ["clusters", "hpldb", "operatorNotes"]),
            ("receipt", ["clusters", "hpldb", "readback", "helmRelease", "spec"]),
            ("receipt", ["clusters", "hpldb", "readback", "helmRelease", "status", "conditions", 0, "message"]),
            ("receipt", ["clusters", "hpldb", "readback", "daemonset", "spec", "template"]),
            ("receipt", ["clusters", "hpldb", "readback", "revisions", "items", 0, "data"]),
            ("receipt", ["clusters", "hpldb", "readback", "controller", "spec", "template", "spec", "containers", 0, "env"]),
            ("receipt", ["clusters", "hpldb", "readback", "nodePods", "items", 0, "metadata", "name"]),
            ("receipt", ["clusters", "hpldb", "readback", "nodePods", "items", 0, "status", "podIP"]),
            ("receipt", ["clusters", "hpldb", "readback", "kustomization", "status", "lastAttemptedRevision"]),
            ("receipt", ["clusters", "bravo", "tests", "fuseDrain", "commands"]),
            ("receipt", ["clusters", "bravo", "tests", "fuseDrain", "artifactURI"]),
            ("candidate", ["operatorNotes"]),
        ]
        for target, path in paths:
            with self.subTest(target=target, path=path):
                candidate, receipt = copy.deepcopy(self.candidate_p), copy.deepcopy(self.receipt_p)
                node = receipt if target == "receipt" else candidate
                for key in path[:-1]:
                    node = node[key]
                node[path[-1]] = "DUMMY-SECRET-injected"
                result = self.qualify_public(candidate, receipt)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("unapproved", result.stderr)
                self.assertFalse(leaks(result.stderr + result.stdout))

    def test_raw_values_in_allowlisted_fields_are_refused(self):
        cases = [
            (["clusters", "hpldb", "readback", "clusterUID"], "dummy-secret-uid"),
            (["clusters", "hpldb", "readback", "nodePods", "items", 0, "spec", "nodeName"], "dummy-secret-node"),
            (["clusters", "hpldb", "readback", "nodePods", "items", 0, "status", "containerStatuses", 0, "imageID"], "docker-pullable://x/y@sha256:" + "7" * 64),
            (["clusters", "hpldb", "readback", "quarantineExceptions"], ["dummy-secret-volume"]),
            (["clusters", "hpldb", "tests", "fuseDrain", "commandsSHA256"], "ssh dummy-secret-host"),
        ]
        for path, value in cases:
            with self.subTest(path=path):
                receipt = copy.deepcopy(self.receipt_p)
                node = receipt
                for key in path[:-1]:
                    node = node[key]
                node[path[-1]] = value
                result = self.qualify_public(None, receipt)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(leaks(result.stderr + result.stdout))

    def test_invalid_map_value_does_not_echo_submitted_key(self):
        candidate = copy.deepcopy(self.candidate_p)
        candidate["resolvedImageDigests"]["dummy-secret-registry.internal/driver@sha256:" + "9" * 64] = ["invalid"]
        result = self.qualify_public(candidate)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("expected sha256 digest", result.stderr)
        self.assertFalse(leaks(result.stderr + result.stdout))

    def test_aliases_keep_every_relationship_check(self):
        def tampered(mutate, rebind_candidate=False):
            candidate, receipt = copy.deepcopy(self.candidate_p), copy.deepcopy(self.receipt_p)
            mutate(candidate, receipt)
            if rebind_candidate:
                receipt["candidateSHA256"] = canonical_sha256(candidate)
                for result in receipt["clusters"].values():
                    result["readback"]["candidateSHA256"] = receipt["candidateSHA256"]
            return self.qualify_public(candidate, receipt)

        def hpldb(receipt):
            return receipt["clusters"]["hpldb"]["readback"]

        cases = {
            "cluster UID differs": lambda c, r: hpldb(r).update(clusterUID="uid-999"),
            "unowned node pod": lambda c, r: hpldb(r)["nodePods"]["items"][0]["metadata"]["ownerReferences"][0].update(uid="uid-999"),
            "duplicate node pod": lambda c, r: hpldb(r)["nodePods"]["items"][1]["spec"].update(nodeName=hpldb(r)["nodePods"]["items"][0]["spec"]["nodeName"]),
            "old node revision": lambda c, r: hpldb(r)["nodePods"]["items"][0]["metadata"]["labels"].update({"controller-revision-hash": "revision-999"}),
            "old controller revision": lambda c, r: hpldb(r)["controller"]["status"].update(updateRevision="revision-999"),
            "quarantine exception inventory changed": lambda c, r: hpldb(r).update(quarantineExceptions="quarantine-999"),
            "unowned control pod": lambda c, r: hpldb(r)["controlPods"]["items"][0]["metadata"]["ownerReferences"][0].update(uid="uid-999"),
            "revision not owned by daemonset": lambda c, r: hpldb(r)["revisions"]["items"][0]["metadata"]["ownerReferences"][0].update(uid="uid-999"),
            "container not ready at candidate digest": lambda c, r: hpldb(r)["nodePods"]["items"][0]["status"]["containerStatuses"][0].update(imageID="nudevco/opennebula-csi@sha256:" + "9" * 64),
            "candidate digest differs": lambda c, r: c["nodeRevisions"].update(hpldb="revision-999"),
            "native provider patch differs": lambda c, r: r.update(providerVersion="7.4.0"),
            "different restricted candidate": lambda c, r: r.update(restrictedCandidateSHA256="0" * 64),
            "node rollout incomplete": lambda c, r: hpldb(r)["daemonset"]["status"].update(numberReady=2),
        }
        for message, mutate in cases.items():
            with self.subTest(message=message):
                result = tampered(mutate)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)
        # A rebound candidate cannot move the expected revision either.
        result = tampered(lambda c, r: c["nodeRevisions"].update(hpldb="revision-999"), True)
        self.assertNotEqual(result.returncode, 0)

    def test_summary_carries_outcomes_and_hashes_only(self):
        result = self.cli(
            "summary",
            "--candidate", str(self.public / "candidate.json"),
            "--evidence", str(self.public / "native-projection.json"),
            "--qualification-run", "4242",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        summary = json.loads(result.stdout)
        self.assertEqual(summary["kind"], "OpenNebulaNativeQualificationSummary/v1")
        self.assertEqual(summary["provenance"]["restrictedEvidenceSHA256"], self.restricted_hash)
        self.assertEqual(
            summary["provenance"]["projectedEvidenceSHA256"],
            hashlib.sha256((self.public / "native-projection.json").read_bytes()).hexdigest(),
        )
        self.assertNotIn("readback", result.stdout)
        self.assertNotIn("uid-", result.stdout)
        self.assertFalse(leaks(result.stdout))


def git(directory, *args):
    return subprocess.check_output(
        ["git", "-C", str(directory), "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", *args],
        text=True,
        stderr=subprocess.PIPE,
    ).strip()


def workflow_step(workflow, job, name):
    data = yaml.safe_load((ROOT / ".github/workflows" / workflow).read_text())
    steps = data["jobs"][job]["steps"]
    return data, next(s for s in steps if s.get("name") == name)


class WorkflowPublicationTest(RestrictedFixture, unittest.TestCase):
    """Run the real workflow steps against a local checkout; no GitHub access."""

    chart_version = "0.6.0-rc.2.one.7.4.2"

    def setUp(self):
        compat.ReleaseCompatibilityTest.setUp(self)
        self.checkout = self.root / "checkout"
        shutil.copytree(HACK, self.checkout / "hack", ignore=shutil.ignore_patterns("__pycache__", "test_*"))
        self.chart = self.checkout / "helm/opennebula-csi/Chart.yaml"
        self.chart.parent.mkdir(parents=True)
        self.chart.write_text(yaml.safe_dump({
            "apiVersion": "v2", "name": "opennebula-csi",
            "version": self.chart_version, "appVersion": f"v{self.chart_version}",
        }))
        git(self.checkout, "init", "-q")
        git(self.checkout, "add", "hack", "helm")
        git(self.checkout, "commit", "-qm", "fixture")
        self.sha = git(self.checkout, "rev-parse", "HEAD")
        tree = git(self.checkout, "rev-parse", "HEAD^{tree}")
        self.restricted_candidate, self.restricted_receipt = self.build_restricted(self.sha, tree, self.chart_version)
        self.approval = self.project_files(self.root / "public")
        self.restricted_hash = self.approval["restricted_evidence_sha256"]
        self.public = self.root / "public"

    def run_step(self, script, env):
        return subprocess.run(
            ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
            cwd=self.checkout,
            env=dict(
                os.environ,
                GITHUB_SHA=self.sha,
                UV_OFFLINE="1",
                UV_PYTHON=getattr(sys, "_base_executable", sys.executable),
                **env,
            ),
            text=True,
            capture_output=True,
        )

    def qualification_step(self, candidate, receipt, restricted, projection):
        event = self.root / "workflow-event.json"
        event.write_text(json.dumps({"inputs": {
            "candidate_json": candidate,
            "qualification_json": receipt,
            "restricted_evidence_sha256": restricted,
            "projection_sha256": projection,
        }}))
        shutil.rmtree(self.checkout / "qualification", ignore_errors=True)
        script = """PYTHONPATH=hack uv run --no-project --with PyYAML==6.0.3 python - <<'PYCODE'
import os
from pathlib import Path
from evidence_input import EvidenceError
from release_attestation import read_dispatch
from check_committed_chart import main

try:
    files, candidate, digest = read_dispatch(Path(os.environ["GITHUB_EVENT_PATH"]))
except EvidenceError as exc:
    raise SystemExit(str(exc))
candidate_path = Path("approved-candidate.json")
candidate_path.write_bytes(files["candidate.json"])
main(["--allow-published-rc1", "--source-commit", os.environ["GITHUB_SHA"], "--evidence", str(candidate_path)])
directory = Path("qualification")
directory.mkdir()
for name, data in files.items():
    (directory / name).write_bytes(data)
PYCODE
"""
        return self.run_step(script, {"GITHUB_EVENT_PATH": str(event)})

    def uploaded(self):
        data, _ = workflow_step("native-qualification.yaml", "record", "Verify reviewed qualification and published candidate")
        upload = next(s for s in data["jobs"]["record"]["steps"] if str(s.get("uses", "")).startswith("actions/upload-artifact@"))
        self.assertEqual(upload["with"]["path"], "qualification/")
        return sorted(str(path.relative_to(self.checkout)) for path in (self.checkout / "qualification").iterdir())

    def test_qualification_workflow_accepts_only_the_bound_projection(self):
        candidate = (self.public / "candidate.json").read_text()
        receipt = (self.public / "native-projection.json").read_text()
        source_hash = self.approval["projection_sha256"]
        result = self.qualification_step(candidate, receipt, self.restricted_hash, source_hash)
        self.assertEqual(result.returncode, 0, result.stderr)
        artifact = self.uploaded()
        self.assertEqual(artifact, [
            "qualification/candidate.json", "qualification/native-projection.json",
        ])
        self.assertCountEqual(
            [path.name for path in (self.checkout / "qualification").iterdir()],
            ["candidate.json", "native-projection.json"],
        )
        self.assertEqual((self.checkout / artifact[0]).read_bytes(), candidate.encode())
        self.assertEqual((self.checkout / artifact[1]).read_bytes(), receipt.encode())
        for path in artifact:
            self.assertFalse(leaks((self.checkout / path).read_bytes()), path)

        cases = [
            ("raw receipt and candidate", (self.restricted / "candidate.json").read_text(), (self.restricted / "native.json").read_text(), self.restricted_hash),
            ("raw receipt", candidate, (self.restricted / "native.json").read_text(), self.restricted_hash),
            ("unbound restricted hash", candidate, receipt, "0" * 64),
            ("blank restricted hash", candidate, receipt, ""),
            ("private text in restricted hash", candidate, receipt, "DUMMY-SECRET-hash"),
            ("extra field", candidate, json.dumps(dict(json.loads(receipt), notes="DUMMY-SECRET-x")), self.restricted_hash),
            *((message, c, r, self.restricted_hash) for c, r, message in ambiguous_inputs(candidate, receipt)),
        ]
        for label, c, r, h in cases:
            with self.subTest(case=label):
                result = self.qualification_step(c, r, h, hashlib.sha256(r.encode()).hexdigest())
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(leaks(result.stdout + result.stderr))
                self.assertFalse((self.checkout / "qualification").exists())

        changed_gate = json.loads(receipt)
        changed_gate["clusters"]["bravo"]["tests"]["createDelete"]["backendReceiptsSHA256"] = "f" * 64
        changed_window = json.loads(receipt)
        changed_window["clusters"]["hpldb"]["observationStartedAt"] = "2025-12-31T00:00:00+00:00"
        for changed_receipt, approved_hash in (
            (receipt, ""),
            (receipt, "0" * 64),
            (receipt + "\n", source_hash),
            (json.dumps(changed_gate, sort_keys=True, separators=(",", ":")), source_hash),
            (json.dumps(changed_window, sort_keys=True, separators=(",", ":")), source_hash),
        ):
            with self.subTest(approved_hash=approved_hash, changed=changed_receipt != receipt):
                result = self.qualification_step(candidate, changed_receipt, self.restricted_hash, approved_hash)
                self.assertNotEqual(result.returncode, 0)
                if approved_hash:
                    self.assertIn("projection bytes differ from approved SHA-256", result.stderr)
                self.assertFalse(leaks(result.stdout + result.stderr))
                self.assertFalse((self.checkout / "qualification").exists())

    def promotion_download(self, files, *, workflow_path=".github/workflows/native-qualification.yaml"):
        _, step = workflow_step("promote-csi.yaml", "promote", "Download trusted qualification artifact")
        artifact = self.root / "artifact"
        shutil.rmtree(artifact, ignore_errors=True)
        artifact.mkdir()
        for name, data in files.items():
            (artifact / name).write_bytes(data)
        binaries = self.root / "bin"
        binaries.mkdir(exist_ok=True)
        fake_gh = binaries / "gh"
        fake_gh.write_text(
            "#!" + sys.executable + "\n"
            "import json, os, shutil, sys\n"
            "args = sys.argv[1:]\n"
            "if args[0] == 'api':\n"
            "    print(json.dumps({'path': os.environ['WORKFLOW_PATH'], 'head_sha': os.environ['GITHUB_SHA'], 'conclusion': 'success', 'event': 'workflow_dispatch'}))\n"
            "elif args[:2] == ['run', 'download']:\n"
            "    target = args[args.index('--dir') + 1]\n"
            "    shutil.copytree(os.environ['ARTIFACT'], target)\n"
            "else:\n"
            "    sys.exit(3)\n"
        )
        fake_gh.chmod(0o755)
        for leftover in ("qualification", "qualification-summary.json"):
            path = self.checkout / leftover
            shutil.rmtree(path, ignore_errors=True) if path.is_dir() else path.unlink(missing_ok=True)
        python = shutil.which("python3")
        if not (binaries / "python3").exists():
            (binaries / "python3").symlink_to(python)
        return self.run_step(step["run"], {
            "PATH": str(binaries) + os.pathsep + os.environ["PATH"],
            "ARTIFACT": str(artifact), "RUN_ID": "4242", "GH_TOKEN": "fixture", "GITHUB_REPOSITORY": "fixture/fixture",
            "WORKFLOW_PATH": workflow_path,
        })

    def test_promotion_download_accepts_only_the_qualification_workflow_path(self):
        files = {name: (self.public / name).read_bytes() for name in ("candidate.json", "native-projection.json")}
        canonical_path = ".github/workflows/native-qualification.yaml"
        for workflow_path, accepted in (
            (canonical_path, True),
            (canonical_path + "@main", True),
            (canonical_path + "@refs/heads/release@candidate", True),
            (canonical_path + "@", False),
            (".github/workflows/other.yaml@main", False),
            (canonical_path + ".old@main", False),
        ):
            with self.subTest(workflow_path=workflow_path):
                result = self.promotion_download(files, workflow_path=workflow_path)
                if accepted:
                    self.assertEqual(result.returncode, 0, result.stderr)
                else:
                    self.assertNotEqual(result.returncode, 0)
                self.assertEqual((self.checkout / "qualification").exists(), accepted)
                self.assertEqual((self.checkout / "qualification-summary.json").exists(), accepted)

    def test_unpublished_rc1_qualification_and_stable_publication_are_refused(self):
        chart = yaml.safe_load(self.chart.read_text())
        chart.update(version="0.6.0-rc.1.one.7.4.2", appVersion="v0.6.0-rc.1.one.7.4.2")
        self.chart.write_text(yaml.safe_dump(chart))
        git(self.checkout, "add", "helm")
        git(self.checkout, "commit", "-qm", "alternate commit with RC1 chart metadata")
        self.sha = git(self.checkout, "rev-parse", "HEAD")
        tree = git(self.checkout, "rev-parse", "HEAD^{tree}")
        self.restricted_candidate, self.restricted_receipt = self.build_restricted(self.sha, tree)
        workspace, payload = ProjectionTest.realistic_dispatch_fixture(self, 1, snapshotter=False)
        self.assertLessEqual(len(json.dumps(payload, separators=(",", ":"))), 65535)
        result = self.qualification_step(
            payload["inputs"]["candidate_json"], payload["inputs"]["qualification_json"],
            payload["inputs"]["restricted_evidence_sha256"], payload["inputs"]["projection_sha256"],
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("qualification is limited to the published OpenNebula 7.4.2 RC1 source", result.stderr)
        self.assertFalse((self.checkout / "qualification").exists())
        result = self.promotion_download({
            name: (workspace / "public" / name).read_bytes()
            for name in ("candidate.json", "native-projection.json")
        })
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assert_promotion_stops_before_login(
            "stable publication is on hold for the OpenNebula 7.4.2 RC1 candidate",
        )

    def assert_promotion_stops_before_login(self, message):
        data, download = workflow_step("promote-csi.yaml", "promote", "Download trusted qualification artifact")
        steps = data["jobs"]["promote"]["steps"]
        reached_login = False
        for step in steps[steps.index(download) + 1:]:
            if step.get("uses", "").startswith("docker/login-action@"):
                reached_login = True
                break
            if "run" in step:
                result = self.run_step(step["run"], {})
                if result.returncode:
                    break
        self.assertFalse(reached_login)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(message, result.stderr)

    def test_workflows_require_committed_version_and_app_version(self):
        valid = yaml.safe_load(self.chart.read_text())
        mismatch = "committed chart metadata differs from the qualified candidate"
        for field, bad_value in (
            ("version", "0.6.0-rc.1.one.7.4.3"),
            ("appVersion", "v0.6.0-rc.1.one.7.4.3"),
        ):
            with self.subTest(field=field):
                self.chart.write_text(yaml.safe_dump({**valid, field: bad_value}))
                git(self.checkout, "add", "helm")
                git(self.checkout, "commit", "-qm", "mismatched chart identity")
                self.sha = git(self.checkout, "rev-parse", "HEAD")
                self.build_restricted(self.sha, git(self.checkout, "rev-parse", "HEAD^{tree}"), self.chart_version)
                public = self.root / field
                approval = self.project_files(public)
                candidate = (public / "candidate.json").read_bytes()
                projection = (public / "native-projection.json").read_bytes()

                self.chart.write_text(yaml.safe_dump(valid))
                record = self.qualification_step(
                    candidate.decode(), projection.decode(),
                    approval["restricted_evidence_sha256"], approval["projection_sha256"],
                )
                self.assertNotEqual(record.returncode, 0)
                self.assertIn(mismatch, record.stderr)
                self.assertFalse((self.checkout / "qualification").exists())

                download = self.promotion_download({
                    "candidate.json": candidate, "native-projection.json": projection,
                })
                self.assertEqual(download.returncode, 0, download.stderr)
                self.assert_promotion_stops_before_login(mismatch)

    def test_promotion_requires_exact_artifact_and_publishes_only_the_summary(self):
        result = self.qualification_step(
            (self.public / "candidate.json").read_text(),
            (self.public / "native-projection.json").read_text(),
            self.restricted_hash,
            self.approval["projection_sha256"],
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        good = {Path(name).name: (self.checkout / name).read_bytes() for name in self.uploaded()}
        result = self.promotion_download(good)
        self.assertEqual(result.returncode, 0, result.stderr)
        summary = (self.checkout / "qualification-summary.json").read_bytes()
        self.assertFalse(leaks(summary))
        provenance = json.loads(summary)["provenance"]
        self.assertEqual(provenance["restrictedEvidenceSHA256"], self.restricted_hash)
        self.assertEqual(provenance["projectedEvidenceSHA256"], self.approval["projection_sha256"])
        self.assertEqual(
            provenance["projectedEvidenceSHA256"], hashlib.sha256(good["native-projection.json"]).hexdigest(),
        )

        # The release step attaches the summary and the stable chart, never qualification JSON.
        from test_review_promotion import run_promote_step, released

        outcome, commands, _ = run_promote_step(summary=summary)
        self.assertEqual(outcome.returncode, 0, outcome.stderr)
        (release,) = released(commands)
        notes = release.index("--notes") + 1
        self.assertEqual(release[notes + 1:], ["qualification-summary.json", "_stable/opennebula-csi-0.6.0.tgz"])

        rebound = json.loads(good["candidate.json"])
        rebound["nodeRevisions"]["hpldb"] = "revision-999"
        bad = {
            "raw receipt added": dict(good, **{"native.json": (self.restricted / "native.json").read_bytes()}),
            "raw receipt instead": {"candidate.json": good["candidate.json"], "native.json": (self.restricted / "native.json").read_bytes()},
            "extra file": dict(good, **{"notes.txt": b"DUMMY-SECRET"}),
            "missing projection": {"candidate.json": good["candidate.json"]},
            "unapproved field": dict(good, **{"native-projection.json": json.dumps(dict(json.loads(good["native-projection.json"]), notes="x")).encode()}),
            "raw candidate": dict(good, **{"candidate.json": (self.restricted / "candidate.json").read_bytes()}),
            "rebound candidate": dict(good, **{"candidate.json": json.dumps(rebound).encode()}),
        }
        for label, files in bad.items():
            with self.subTest(case=label):
                result = self.promotion_download(files)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((self.checkout / "qualification-summary.json").exists() and (self.checkout / "qualification-summary.json").stat().st_size)


if __name__ == "__main__":
    unittest.main()
