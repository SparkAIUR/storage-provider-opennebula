#!/usr/bin/env python3
"""Package a stable chart around the exact qualified image; compare rendered behavior.
Requires PyYAML. Does not push or publish; binary VendorVersion remains its RC identity.
"""

import argparse
import io
import json
import re
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path
import yaml
from evidence_input import EvidenceError, require, strict_json_loads
from upgrade_evidence import validate_receipt
import qualification_projection


def normalized(documents):
    out = []
    for obj in yaml.safe_load_all(documents):
        if obj is None:
            continue

        def walk(value):
            if isinstance(value, dict):
                return {k: walk(v) for k, v in value.items() if k != "helm.sh/chart"}
            if isinstance(value, list):
                return [walk(v) for v in value]
            return value

        out.append(walk(obj))
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candidate", type=Path, required=True)
    p.add_argument("--receipt", type=Path, required=True)
    p.add_argument("--version", required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    require(
        re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", a.version),
        "stable semantic version required",
    )
    try:
        candidate = strict_json_loads(a.candidate.read_bytes())
        receipt = strict_json_loads(a.receipt.read_bytes())
        if receipt.get("kind") == qualification_projection.PROJECTION_KIND:
            qualification_projection.validate_public(receipt, candidate)
        else:
            validate_receipt(receipt, candidate, stable=True)
        images = candidate["images"]
        driver_pin = images["opennebula-csi"]
        require(
            images.get("inventory-controller", driver_pin) == driver_pin,
            "chart requires the qualified inventory and CSI driver image references to match",
        )
        require(
            a.version == candidate["chartVersion"].split("-rc.")[0],
            "stable version does not match qualified candidate",
        )
    except EvidenceError as exc:
        p.exit(1, f"{exc}\n")
    except (
        ValueError, KeyError, TypeError, AttributeError, IndexError,
        OSError, RecursionError, OverflowError,
    ):
        p.exit(1, "malformed qualification evidence\n")
    require(
        subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        == candidate["sourceCommit"],
        "source commit differs",
    )
    tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
    require(tree == candidate["sourceTree"], "source tree differs")
    require(
        not subprocess.check_output(
            ["git", "status", "--porcelain", "--untracked-files=no"], text=True
        ).strip(),
        "source tree must be clean",
    )
    with tempfile.TemporaryDirectory() as tmp:
        source = Path("helm/opennebula-csi")
        frozen = Path(tmp) / source
        stable = Path(tmp) / "stable"
        archive = subprocess.check_output(["git", "archive", tree, "--", str(source)])
        with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as files:
            require(
                all(member.isfile() or member.isdir() for member in files.getmembers()),
                "committed chart must contain only regular files and directories",
            )
            files.extractall(tmp, filter="data")
        chart = yaml.safe_load((frozen / "Chart.yaml").read_text())
        require(
            chart["version"] == candidate["chartVersion"]
            and chart["appVersion"] == "v" + candidate["chartVersion"],
            "committed chart metadata differs from the qualified candidate",
        )
        values = yaml.safe_load((frozen / "values.yaml").read_text())
        values["snapshotter"]["image"] = ""
        repo, digest = driver_pin.split("@")
        values["image"]["repository"] = repo
        values["image"]["digest"] = digest
        mapping = {
            "provisioner": "csi-provisioner",
            "attacher": "csi-attacher",
            "resizer": "csi-resizer",
            "registrar": "csi-node-driver-registrar",
            "liveness": "liveness-probe",
            "snapshotter": "csi-snapshotter",
        }
        for key, name in mapping.items():
            require(
                name in candidate["images"], "missing frozen sidecar image: " + name
            )
            repo, digest = candidate["images"][name].split("@")
            values["sidecarImages"][key].update(repository=repo, digest=digest)
        (frozen / "values.yaml").write_text(yaml.safe_dump(values, sort_keys=False))
        shutil.copytree(frozen, stable)
        chart["version"] = a.version
        (stable / "Chart.yaml").write_text(yaml.safe_dump(chart, sort_keys=False))

        def render(path):
            return subprocess.check_output(
                [
                    "helm",
                    "template",
                    "opennebula-csi",
                    str(path),
                    "--namespace",
                    "kube-system",
                    "--set",
                    "credentials.existingSecret.name=qualification-existing-secret",
                    "--include-crds",
                ],
                text=True,
            )

        # Render one fresh local TLS fixture, then give both renderers the same
        # lookup response. This models the existing Secret branch without ignoring
        # any Secret/CA bytes. Never package the fixture or contact a real cluster.
        initial = list(yaml.safe_load_all(render(frozen)))
        secrets = [
            o
            for o in initial
            if o and o.get("kind") == "Secret" and o.get("type") == "kubernetes.io/tls"
        ]
        require(len(secrets) == 1, "expected exactly one generated webhook TLS fixture")
        secret = secrets[0]
        webhooks = [
            o for o in initial if o and o.get("kind") == "MutatingWebhookConfiguration"
        ]
        require(
            len(webhooks) == 1
            and all(
                w["clientConfig"]["caBundle"] == secret["data"]["ca.crt"]
                for w in webhooks[0]["webhooks"]
            ),
            "fixture TLS CA binding differs",
        )
        lookup = '{{- $existing := lookup "v1" "Secret" $namespace $secretName -}}'
        fixture = (
            "{{- $existing := fromJson "
            + json.dumps(json.dumps({"data": secret["data"]}))
            + " -}}"
        )
        originals = {}
        for path in (frozen, stable):
            template = path / "templates/last-node-preference-webhook.yaml"
            original = template.read_text()
            require(
                original.count(lookup) == 1,
                "webhook lookup contract changed; review equivalence fixture",
            )
            originals[template] = original
            template.write_text(original.replace(lookup, fixture))
        require(
            normalized(render(frozen)) == normalized(render(stable)),
            "stable chart changes rendered behavior",
        )
        for template, original in originals.items():
            template.write_text(
                original
            )  # never package the local test key/certificate
        a.output.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["helm", "package", str(stable), "--destination", str(a.output)], check=True
        )


if __name__ == "__main__":
    main()
