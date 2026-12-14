import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml


class SnapshotterRenderTest(unittest.TestCase):
    def test_snapshotter_selection_and_supervised_rollout(self):
        chart = Path(__file__).resolve().parents[1] / "helm/opennebula-csi"
        digest = "sha256:" + "b" * 64
        default_rendered = subprocess.check_output(
            ["helm", "template", "fixture", str(chart), "--set", "credentials.existingSecret.name=fixture"],
            text=True,
        )
        default_objects = [o for o in yaml.safe_load_all(default_rendered) if o]
        default_controller = next(o for o in default_objects if o["kind"] == "StatefulSet")
        default_images = {c["name"]: c["image"] for c in default_controller["spec"]["template"]["spec"]["containers"]}
        self.assertNotIn("csi-snapshotter", default_images)
        for overrides, expected in [
            ({}, "registry.k8s.io/sig-storage/csi-snapshotter:v8.7.0"),
            ({"sidecarImages.snapshotter.digest": digest}, "registry.k8s.io/sig-storage/csi-snapshotter@" + digest),
            ({"snapshotter.image": "registry.example/snapshotter:legacy", "sidecarImages.snapshotter.digest": digest}, "registry.example/snapshotter:legacy"),
        ]:
            with self.subTest(overrides=overrides):
                command = [
                    "helm", "template", "fixture", str(chart),
                    "--set", "credentials.existingSecret.name=fixture",
                    "--set", "featureGates.cephfsSnapshots=true",
                ]
                for key, value in overrides.items():
                    command += ["--set-string", key + "=" + value]
                rendered = subprocess.check_output(command, text=True)
                objects = [o for o in yaml.safe_load_all(rendered) if o]
                controller = next(o for o in objects if o["kind"] == "StatefulSet")
                images = {c["name"]: c["image"] for c in controller["spec"]["template"]["spec"]["containers"]}
                self.assertEqual(images["csi-snapshotter"], expected)
                node = next(o for o in objects if o["kind"] == "DaemonSet")
                self.assertEqual(node["spec"]["updateStrategy"], {"type": "OnDelete"})


class MandatoryPreflightProviderRenderTest(unittest.TestCase):
    def test_controller_and_mandatory_hook_use_the_same_provider_inputs(self):
        chart = Path(__file__).resolve().parents[1] / "helm/opennebula-csi"
        endpoint = {"name": "ONE_XMLRPC", "value": "https://fixture.example/RPC2"}
        auth = {"name": "ONE_AUTH", "valueFrom": {"secretKeyRef": {"name": "shared-auth", "key": "one"}}}
        bridge = {"name": "ONE_CSI_CEPH_BRIDGE_IDENTITIES", "valueFrom": {
            "configMapKeyRef": {"name": "bridge", "key": "identities"},
        }}
        different_endpoint = dict(endpoint, value="https://fixture-mismatch.invalid/RPC2")
        different_auth = dict(auth, valueFrom={"secretKeyRef": {"name": "fixture-mismatch", "key": "one"}})
        different_bridge = dict(bridge, value="fixture-mismatch")
        for mode, shared, extra, rejected_field in (
            ("mandatory", [], [different_endpoint], "ONE_XMLRPC"),
            ("mandatory", [endpoint, auth, bridge], [endpoint, auth, bridge, {"name": "UNRELATED", "value": "ok"}], None),
            ("mandatory", [endpoint, auth], [different_auth], "ONE_AUTH"),
            ("mandatory", [bridge], [different_bridge], "ONE_CSI_CEPH_BRIDGE_IDENTITIES"),
            ("mandatory", [endpoint, endpoint], [], "ONE_XMLRPC"),
            ("mandatory", [auth], [auth, auth], "ONE_AUTH"),
            ("mandatory", [dict(endpoint, value="$(UNRELATED)")], [], "ONE_XMLRPC"),
            ("advisory", [endpoint], [different_endpoint], None),
            ("disabled", [endpoint], [different_endpoint], None),
        ):
            with self.subTest(mode=mode, shared=shared, extra=extra):
                values = {
                    "credentials": {"existingSecret": {"name": "fixture"}},
                    "driver": {"env": shared}, "controller": {"extraEnv": extra},
                    "preflight": {"enabled": mode != "disabled", "failReleaseOnError": mode == "mandatory"},
                }
                with tempfile.TemporaryDirectory() as tmp:
                    overrides = Path(tmp) / "values.yaml"
                    overrides.write_text(yaml.safe_dump(values))
                    rendered = subprocess.run(
                        ["helm", "template", "fixture", str(chart), "-f", str(overrides)],
                        capture_output=True, text=True,
                    )
                if rejected_field:
                    self.assertNotEqual(rendered.returncode, 0)
                    self.assertIn(rejected_field, rendered.stderr)
                    self.assertNotIn("fixture-mismatch", rendered.stderr + rendered.stdout)
                    continue
                self.assertEqual(rendered.returncode, 0, rendered.stderr)
                objects = [o for o in yaml.safe_load_all(rendered.stdout) if o]
                controller = next(o for o in objects if o["kind"] == "StatefulSet")
                hook = next((o for o in objects if o["kind"] == "Job"
                             and o["metadata"]["labels"].get("app.kubernetes.io/component") == "preflight"), None)
                controller_env = {e["name"]: e for e in next(
                    c for c in controller["spec"]["template"]["spec"]["containers"] if c["name"] == "opennebula-csi"
                )["env"]}
                if mode == "mandatory":
                    hook_env = {e["name"]: e for e in hook["spec"]["template"]["spec"]["containers"][0]["env"]}
                    for expected in (endpoint, auth, bridge):
                        self.assertEqual(controller_env[expected["name"]], expected)
                        self.assertEqual(hook_env[expected["name"]], expected)
                    self.assertEqual(controller_env["UNRELATED"]["value"], "ok")
                else:
                    self.assertEqual(controller_env["ONE_XMLRPC"], different_endpoint)
                    self.assertEqual(hook is None, mode == "disabled")


HACK = Path(__file__).resolve().parent
BUILDX = json.loads((HACK / "testdata/buildx-0.31.1-imagetools-inspect.json").read_text())
QUALIFIED_DIGEST = "sha256:" + "a" * 64


def promote_script():
    workflow = yaml.safe_load((HACK.parent / ".github/workflows/promote-csi.yaml").read_text())
    return next(s["run"] for s in workflow["jobs"]["promote"]["steps"] if s.get("name") == "Verify exact source and promote image without rebuilding")


# Fake docker: `imagetools inspect` answers with Buildx 0.31.1's recorded stdout for
# the requested --format, so the step is exercised against the real formatter contract.
# READBACK selects a per-registry descriptor override to model wrong or broken readbacks.
FAKE = """import io, json, os, sys, tarfile
from pathlib import Path
name = Path(sys.argv[0]).name
with open(os.environ["CALLS"], "a") as out:
    out.write(json.dumps([name, *sys.argv[1:]]) + "\\n")
if name == "docker" and sys.argv[1:4] == ["buildx", "imagetools", "inspect"]:
    ref = sys.argv[4]
    template = sys.argv[sys.argv.index("--format") + 1]
    override = json.loads(os.environ.get("READBACK", "{}")).get(ref.split("/")[0])
    if override is not None:
        sys.stdout.write(override)
    else:
        formats = json.loads(Path(os.environ["BUILDX"]).read_text())["formats"]
        sys.stdout.write(formats[template].replace("{name}", ref).replace("{digest}", os.environ["DIGEST"]))
elif name == "uv":
    args = sys.argv[1:]
    if "hack/promote_chart.py" not in args:
        sys.exit(3)
    version = args[args.index("--version") + 1]
    output = Path(args[args.index("--output") + 1])
    output.mkdir()
    with tarfile.open(output / f"opennebula-csi-{version}.tgz", "w:gz") as archive:
        data = f"name: opennebula-csi\\nversion: {version}\\n".encode()
        member = tarfile.TarInfo("opennebula-csi/Chart.yaml")
        member.size = len(data)
        archive.addfile(member, io.BytesIO(data))
elif name == "gh" and sys.argv[1:3] == ["release", "create"]:
    summary, chart = sys.argv[-2:]
    if not Path(summary).is_file() or not Path(chart).is_file() or not tarfile.is_tarfile(chart):
        sys.exit(4)
"""


def run_promote_step(tag_state="absent", readback=None, summary=b"{}"):
    """Run the workflow step in a local fixture checkout."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        origin = root / "origin"
        origin.mkdir()

        def git(directory, *args):
            return subprocess.check_output(["git", "-C", str(directory), "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", *args], text=True, stderr=subprocess.PIPE).strip()

        git(origin, "init", "-q")
        (origin / "source").write_text("qualified candidate")
        git(origin, "add", "source")
        git(origin, "commit", "-qm", "qualified candidate")
        qualified = git(origin, "rev-parse", "HEAD")
        tree = git(origin, "rev-parse", "HEAD^{tree}")
        (origin / "source").write_text("later default branch")
        git(origin, "commit", "-qam", "later default branch")
        if tag_state in ("matching", "different"):
            git(origin, "tag", "v0.6.0", qualified if tag_state == "matching" else "HEAD")
        if tag_state == "annotated":
            git(origin, "tag", "-a", "v0.6.0", qualified, "-m", "qualified")
        checkout = root / "checkout"
        checkout.mkdir()
        git(checkout, "init", "-q")
        git(checkout, "remote", "add", "origin", str(origin))
        git(checkout, "fetch", "origin", qualified)
        git(checkout, "checkout", "--detach", "FETCH_HEAD")
        if tag_state == "remote_failure":
            git(checkout, "remote", "set-url", "origin", str(root / "missing"))
        (checkout / "qualification").mkdir()
        (checkout / "qualification/candidate.json").write_text(json.dumps({"sourceCommit": qualified, "sourceTree": tree, "images": {"opennebula-csi": "registry/driver@" + QUALIFIED_DIGEST}}))
        (checkout / "qualification-summary.json").write_bytes(summary)
        (checkout / "hack").mkdir()
        (checkout / "hack/guard_candidate_publication.py").write_text("pass\n")
        for name in (
            "verify_registry_digest.py", "evidence_input.py",
            "upgrade_evidence.py", "release_version.py",
        ):
            shutil.copy(HACK / name, checkout / "hack" / name)
        binaries = root / "bin"
        binaries.mkdir()
        for name in ("uv", "docker", "gh"):
            executable = binaries / name
            executable.write_text("#!" + sys.executable + "\n" + FAKE)
            executable.chmod(0o755)
        python = shutil.which("python3")
        assert python
        (binaries / "python3").symlink_to(python)
        calls = root / "calls.jsonl"
        env = dict(os.environ, PATH=str(binaries) + os.pathsep + os.environ["PATH"], CALLS=str(calls), GITHUB_SHA=qualified, GITHUB_ACTOR="fixture", GH_TOKEN="fixture", STABLE_TAG="v0.6.0", DIGEST=QUALIFIED_DIGEST, BUILDX=str(HACK / "testdata/buildx-0.31.1-imagetools-inspect.json"), READBACK=json.dumps(readback or {}))
        result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", promote_script()], cwd=checkout, env=env, text=True, capture_output=True)
        commands = [json.loads(line) for line in calls.read_text().splitlines()] if calls.exists() else []
        return result, commands, qualified


def released(commands):
    return [c for c in commands if c[:3] == ["gh", "release", "create"]]


class StableSourceCustodyTest(unittest.TestCase):
    def test_workflow_executes_against_qualified_commit_and_existing_tags(self):
        for tag_state in ("absent", "matching", "annotated", "different", "remote_failure"):
            with self.subTest(tag_state=tag_state):
                result, commands, qualified = run_promote_step(tag_state)
                if tag_state in ("different", "remote_failure"):
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(commands, [])
                else:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    release = released(commands)[0]
                    self.assertEqual(release[3], "v0.6.0")
                    self.assertEqual(release[release.index("--target") + 1], qualified)


class StableDigestReadbackTest(unittest.TestCase):
    """Oracle: Buildx 0.31.1 recorded stdout (hack/testdata) and the qualified candidate digest."""

    def test_both_registries_read_back_structured_digest(self):
        result, commands, _ = run_promote_step()
        self.assertEqual(result.returncode, 0, result.stderr)
        inspected = [c for c in commands if c[:4] == ["docker", "buildx", "imagetools", "inspect"]]
        self.assertEqual(
            sorted(c[4] for c in inspected),
            ["ghcr.io/sparkaiur/opennebula-csi:v0.6.0", "nudevco/opennebula-csi:v0.6.0"],
        )
        self.assertEqual(len(released(commands)), 1)

    def test_both_registries_require_the_top_level_index_digest(self):
        refs = {
            "ghcr.io": "ghcr.io/sparkaiur/opennebula-csi:v0.6.0",
            "nudevco": "nudevco/opennebula-csi:v0.6.0",
        }
        template = "{{json .Manifest}}"
        formats = BUILDX["index_formats"]
        child1 = "sha256:f3ef885033f1bb08e9fb8750309adb2a72dbc2ac79da43892d34c36f5fec9ec4"
        child2 = "sha256:eef5290f46e60774660d53e1fe92ce3bc8d95b5384523721d6aec2fb18557012"
        observed_index = "sha256:90543ee632afcb0fd4dee973c0e9bf9410ee9ce82dbfd9247226656b433b6560"
        descriptor = formats[template].replace("{child2}", child2)
        good = descriptor.replace("{digest}", QUALIFIED_DIGEST).replace("{child1}", child1)
        child_only = descriptor.replace("{digest}", observed_index).replace("{child1}", QUALIFIED_DIGEST)
        expected_inspects = {
            registry: ["docker", "buildx", "imagetools", "inspect", ref, "--format", template]
            for registry, ref in refs.items()
        }
        good_readbacks = dict.fromkeys(refs, good)
        result, commands, _ = run_promote_step(readback=good_readbacks)
        self.assertEqual(result.returncode, 0, result.stderr)
        for inspect in expected_inspects.values():
            self.assertIn(inspect, commands)
        self.assertEqual(len(released(commands)), 1)

        for registry, ref in refs.items():
            text_index = (
                formats["{{.Manifest.Digest}}"].replace("{name}", ref)
                .replace("{digest}", QUALIFIED_DIGEST).replace("{child1}", child1).replace("{child2}", child2)
            )
            for output, message in (
                (child_only, "registry manifest digest differs from the qualified image"),
                (text_index, "registry readback is not a JSON manifest descriptor"),
            ):
                with self.subTest(registry=registry, message=message):
                    result, commands, _ = run_promote_step(readback={**good_readbacks, registry: output})
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(expected_inspects[registry], commands)
                    self.assertIn(message, result.stderr)
                    self.assertEqual(released(commands), [])

    def test_bad_registry_readback_blocks_release(self):
        good = json.loads(BUILDX["formats"]["{{json .Manifest}}"].replace("{digest}", QUALIFIED_DIGEST))
        cases = {
            "duplicate digest": '{"digest":' + json.dumps("sha256:" + "b" * 64) + "," + json.dumps(good)[1:],
            "duplicate mediaType": '{"mediaType":null,' + json.dumps(good)[1:],
            "wrong digest": json.dumps(dict(good, digest="sha256:" + "b" * 64)),
            "missing digest": json.dumps({k: v for k, v in good.items() if k != "digest"}),
            "partial digest": json.dumps(dict(good, digest="sha256:" + "a" * 12)),
            "uppercase digest": json.dumps(dict(good, digest="sha256:" + "A" * 64)),
            "blank digest": json.dumps(dict(good, digest="")),
            "digest with suffix": json.dumps(dict(good, digest=QUALIFIED_DIGEST + "\n")),
            "text formatter block": BUILDX["formats"]["{{.Manifest.Digest}}"].replace("{digest}", QUALIFIED_DIGEST),
            "not json": "sha256:" + "a" * 64,
            "empty output": "",
            "list instead of object": json.dumps([good]),
        }
        for registry in ("ghcr.io", "nudevco"):
            for label, output in cases.items():
                with self.subTest(registry=registry, case=label):
                    result, commands, _ = run_promote_step(readback={registry: output})
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(released(commands), [])

    def test_both_registries_accept_a_matching_digest_without_media_type(self):
        descriptor = json.dumps({"digest": QUALIFIED_DIGEST})
        result, commands, _ = run_promote_step(
            readback={"ghcr.io": descriptor, "nudevco": descriptor},
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(released(commands)), 1)

    def test_verifier_cli_rejects_unqualified_expected_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            readback = Path(tmp) / "readback.json"
            readback.write_text(BUILDX["formats"]["{{json .Manifest}}"].replace("{digest}", QUALIFIED_DIGEST))
            command = [sys.executable, str(HACK / "verify_registry_digest.py"), "--expected"]
            ok = subprocess.run(command + [QUALIFIED_DIGEST, str(readback)], capture_output=True, text=True)
            self.assertEqual((ok.returncode, ok.stdout.strip()), (0, QUALIFIED_DIGEST))
            for expected in ("", "a" * 64, "sha256:" + "a" * 63, "registry/driver@" + QUALIFIED_DIGEST):
                with self.subTest(expected=expected):
                    self.assertNotEqual(subprocess.run(command + [expected, str(readback)], capture_output=True).returncode, 0)


@unittest.skipUnless(os.environ.get("CSI_LOOPBACK_REGISTRY"), "set CSI_LOOPBACK_REGISTRY=127.0.0.1:<port>/<repo>:<tag> of a loopback registry")
class LoopbackBuildxReadbackTest(unittest.TestCase):
    """Optional: real docker buildx against a loopback registry:2; no remote registry access."""

    def test_real_buildx_descriptor_is_accepted_and_text_block_is_not(self):
        ref = os.environ["CSI_LOOPBACK_REGISTRY"]
        host_port, _, image = ref.partition("/")
        host, _, port = host_port.partition(":")
        repo, _, tag = image.rpartition(":")
        self.assertIn(host, ("127.0.0.1", "localhost"))
        self.assertTrue(port.isdecimal() and repo and tag)
        connection = http.client.HTTPConnection("127.0.0.1", int(port), timeout=5)
        self.addCleanup(connection.close)
        connection.request("GET", f"/v2/{repo}/manifests/{tag}", headers={
            "Accept": ", ".join((
                "application/vnd.oci.image.index.v1+json",
                "application/vnd.oci.image.manifest.v1+json",
                "application/vnd.docker.distribution.manifest.list.v2+json",
                "application/vnd.docker.distribution.manifest.v2+json",
            )),
        })
        manifest = connection.getresponse()
        self.assertEqual(manifest.status, 200)
        digest = "sha256:" + hashlib.sha256(manifest.read()).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            descriptor = Path(tmp) / "descriptor.json"
            descriptor.write_bytes(subprocess.check_output(["docker", "buildx", "imagetools", "inspect", ref, "--format", "{{json .Manifest}}"]))
            legacy = Path(tmp) / "legacy.txt"
            legacy.write_bytes(subprocess.check_output([
                "docker", "buildx", "imagetools", "inspect", ref, "--format", "{{.Manifest.Digest}}",
            ]))
            command = [sys.executable, str(HACK / "verify_registry_digest.py"), "--expected"]
            self.assertEqual(subprocess.run(command + [digest, str(descriptor)]).returncode, 0)
            self.assertNotEqual(subprocess.run(command + ["sha256:" + "0" * 64, str(descriptor)], capture_output=True).returncode, 0)
            rejected = subprocess.run(command + [digest, str(legacy)], capture_output=True, text=True)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn("registry readback is not a JSON manifest descriptor", rejected.stderr)


if __name__ == "__main__":
    unittest.main()
