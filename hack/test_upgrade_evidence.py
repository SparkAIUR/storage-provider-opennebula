import copy
import datetime as dt
import hashlib
import json
import unittest
import yaml
from unittest.mock import patch
import subprocess
import sys
import tempfile
from pathlib import Path
from release_version import parse_release_tag
from upgrade_evidence import collect
from upgrade_evidence import evaluate, validate_receipt
from supervise_rollout import validate_drain


BENCHMARK_RUN_LIST_QUERY = [
    "get", "opennebuladatastorebenchmarkruns.storageprovider.opennebula.sparkaiur.io", "-A", "-o", "json",
]
RC1_CHART_QUERY = ("-n", "flux-system", "get", "helmcharts.source.toolkit.fluxcd.io", "opennebula-csi-742-rc1")
RC1_REPOSITORY_QUERY = ("-n", "flux-system", "get", "gitrepositories.source.toolkit.fluxcd.io", "opennebula-csi-742-rc1-pages")


def set_control_pod_images(bundle, images):
    for pod, workload, names in zip(
        bundle["controlPods"]["items"], ("controller", "inventory"),
        (
            ("opennebula-csi", "csi-provisioner", "csi-attacher", "csi-resizer", "liveness-probe"),
            ("inventory-controller",),
        ),
    ):
        containers = [{"name": name, "image": images[name]} for name in names]
        pod["spec"]["containers"] = containers
        pod["status"]["containerStatuses"] = [
            {"name": name, "ready": True, "imageID": images[name]} for name in names
        ]
        bundle[workload]["spec"]["template"]["spec"]["containers"] = copy.deepcopy(containers)


NODE_ACCOUNT = "opennebula-csi-node-sa"
STRICT_BINDING_ENV = {"name": "ONE_CSI_CEPHFS_STRICT_NODE_BINDING", "value": "true"}
INVENTORY_NAMESPACE_ENV = {"name": "ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE", "value": "kube-system"}
NODE_STRICT_ENV = [
    STRICT_BINDING_ENV,
    {"name": "ONE_CSI_NODE_REQUIRE_TOPOLOGY", "value": "true"},
    {"name": "ONE_CSI_FEATURE_GATES", "value": "topologyAccessibility=true"},
    INVENTORY_NAMESPACE_ENV,
    {"name": "NODE_ID", "valueFrom": {"fieldRef": {"apiVersion": "v1", "fieldPath": "spec.nodeName"}}},
]
NODE_ACCOUNT_QUERY = ("-n", "kube-system", "get", "serviceaccount", NODE_ACCOUNT)
NODE_ACCOUNT_RESPONSE = {
    "kind": "ServiceAccount",
    "metadata": {"name": NODE_ACCOUNT, "namespace": "kube-system", "uid": "fixture-node-account"},
}
NODE_CREDENTIAL_MOUNT = {
    "name": "kube-api-access-fixture", "readOnly": True,
    "mountPath": "/var/run/secrets/kubernetes.io/serviceaccount",
}
NODE_CREDENTIAL_VOLUME = {
    "name": "kube-api-access-fixture",
    "projected": {"defaultMode": 420, "sources": [
        {"serviceAccountToken": {"path": "token", "expirationSeconds": 3607}},
        {"configMap": {"name": "kube-root-ca.crt", "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
        {"downwardAPI": {"items": [{"path": "namespace",
                                  "fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.namespace"}}]}},
    ]},
}
NODE_AUTH_QUERIES = {
    ("auth", "can-i", verb, resource,
     "--as=system:serviceaccount:kube-system:opennebula-csi-node-sa",
     "--as-group=system:serviceaccounts", "--as-group=system:serviceaccounts:kube-system",
     "--as-group=system:authenticated", *scope)
    for verb, resource, scope in (
        ("get", "persistentvolumes", ()), ("list", "persistentvolumes", ()),
        ("get", "persistentvolumeclaims", ("--all-namespaces",)),
    )
}


def node_get_query(name):
    return ("auth", "can-i", "get", f"nodes/{name}",
            "--as=system:serviceaccount:kube-system:opennebula-csi-node-sa",
            "--as-group=system:serviceaccounts", "--as-group=system:serviceaccounts:kube-system",
            "--as-group=system:authenticated")


def ready_node_census():
    return {
        "apiVersion": "v1", "kind": "NodeList", "metadata": {"resourceVersion": "40"},
        "items": [
            {"metadata": {"name": name, "uid": f"node-{name}",
                          "labels": {"topology.opennebula.sparkaiur.io/system-ds": "0"}}, "spec": {},
             "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
            for name in ("0", "1", "2")
        ],
    }


def rc1_evidence(candidate, bundle):
    candidate = copy.deepcopy(candidate)
    bundle = copy.deepcopy(bundle)
    candidate["clusterUIDs"]["hpldb"] = "fixture-lab-uid"
    candidate["nodeRevisions"]["hpldb"] = "ds-new"
    candidate["quarantineExceptions"]["hpldb"] = []
    candidate["chartVersion"] = "0.6.0-rc.1.one.7.4.2"
    candidate["chartArchiveSHA256"] = "6" * 64
    candidate["chartPagesCommit"] = "7" * 40
    audited_ids = [21, 42, 63, 84, 105, 126]
    candidate["hpldbPreflightDatastores"] = audited_ids
    bridge_policy = {"version": 1, "datastores": [{
        "datastoreID": 42, "configFingerprint": "sha256:" + "f" * 64,
        "endpoints": [{"endpoint": "192.0.2.10", "hostID": 7, "hostName": "bridge.example.invalid"}],
    }]}
    candidate["hpldbBridgePolicySHA256"] = hashlib.sha256(
        json.dumps(bridge_policy, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    node_pins = {
        "opennebula-csi": "registry/driver@sha256:" + "a" * 64,
        "csi-node-driver-registrar": "registry/registrar@sha256:" + "e" * 64,
        "liveness-probe": "registry/liveness@sha256:" + "f" * 64,
    }
    candidate["images"].update(node_pins)
    candidate["images"]["inventory-controller"] = node_pins["opennebula-csi"]
    for name, digest in (("csi-provisioner", "b"), ("csi-attacher", "c"), ("csi-resizer", "d")):
        candidate["images"][name] = f"registry/{name}@sha256:" + digest * 64
    set_control_pod_images(bundle, candidate["images"])
    for key, pod in zip(("controller", "inventory"), bundle["controlPods"]["items"]):
        pod["spec"]["containers"][0]["env"] = [copy.deepcopy(INVENTORY_NAMESPACE_ENV)]
        bundle[key]["spec"]["template"]["spec"]["containers"][0]["env"] = [copy.deepcopy(INVENTORY_NAMESPACE_ENV)]
    bundle.update(cluster="hpldb", clusterUID="fixture-lab-uid", kubernetesVersion="v1.36.6")
    bundle["nodeCensus"] = ready_node_census()
    artifact_path = f"helmchart/flux-system/opennebula-csi-742-rc1/opennebula-csi-{candidate['chartVersion']}.tgz"
    pages_revision = "gh-pages@sha1:" + "7" * 40
    source_status = {"observedGeneration": 1, "conditions": [
        {"type": "Ready", "status": "True", "observedGeneration": 1},
    ]}
    bundle["chartSource"] = {
        "helmChart": {
            "kind": "HelmChart", "apiVersion": "source.toolkit.fluxcd.io/v1",
            "metadata": {"namespace": "flux-system", "name": "opennebula-csi-742-rc1",
                         "uid": "rc1-chart", "generation": 1},
            "spec": {"chart": f"./charts/candidates/opennebula-csi-{candidate['chartVersion']}.tgz",
                     "reconcileStrategy": "ChartVersion",
                     "sourceRef": {"kind": "GitRepository", "name": "opennebula-csi-742-rc1-pages"}},
            "status": {**copy.deepcopy(source_status), "observedSourceArtifactRevision": pages_revision, "artifact": {
                "revision": candidate["chartVersion"], "digest": "sha256:" + "6" * 64,
                "path": artifact_path, "url": "http://source-controller.flux-system.svc/" + artifact_path,
            }},
        },
        "gitRepository": {
            "kind": "GitRepository", "apiVersion": "source.toolkit.fluxcd.io/v1",
            "metadata": {"namespace": "flux-system", "name": "opennebula-csi-742-rc1-pages",
                         "uid": "rc1-repository", "generation": 1},
            "spec": {"url": "https://github.com/SparkAIUR/storage-provider-opennebula.git",
                     "ref": {"branch": "gh-pages", "commit": "7" * 40}},
            "status": {**copy.deepcopy(source_status), "artifact": {"revision": pages_revision}},
        },
    }
    release = copy.deepcopy(bundle["helmRelease"])
    release["kind"] = "HelmRelease"
    release["metadata"].update(name="opennebula-csi", namespace="kube-system", uid="helmrelease")
    release["spec"] = {"chartRef": {"kind": "HelmChart", "name": "opennebula-csi-742-rc1", "namespace": "flux-system"},
                       "values": {"controller": {"replicaCount": 1},
                                  "node": {"requireTopology": True, "extraEnv": [copy.deepcopy(STRICT_BINDING_ENV)]},
                                  "inventoryController": {"enabled": True, "namespace": "kube-system"},
                                  "featureGates": {"topologyAccessibility": True},
                                  "driver": {"lastNodePreference": {"webhook": {"enabled": False}},
                                             "cephBridgeIdentities": bridge_policy},
                                  "image": {"repository": "registry/driver", "digest": "sha256:" + "a" * 64},
                                  "snapshotter": {"enabled": False},
                                  "preflight": {"enabled": True, "failReleaseOnError": True,
                                                "datastores": list(map(str, audited_ids))}}}
    release["spec"]["waitStrategy"] = {"name": "legacy"}
    release["spec"]["values"]["sidecarImages"] = {
        key: dict(zip(("repository", "digest"), candidate["images"][name].split("@")))
        for key, name in (("provisioner", "csi-provisioner"), ("attacher", "csi-attacher"), ("resizer", "csi-resizer"),
                          ("registrar", "csi-node-driver-registrar"), ("liveness", "liveness-probe"))
    }
    for action in ("install", "upgrade"):
        release["spec"][action] = {
            "strategy": {"name": "RemediateOnFailure"},
            "disableWait": False, "disableWaitForJobs": False,
            "remediation": {"retries": 0, "remediateLastFailure": False},
        }
    release["spec"]["upgrade"]["cleanupOnFail"] = False
    release["status"]["lastAttemptedRevision"] = candidate["chartVersion"]
    release["status"]["lastAttemptedConfigDigest"] = "sha256:" + "a" * 64
    release["status"]["conditions"] = [{
        "type": "Ready", "status": "True", "reason": "UpgradeSucceeded",
        "observedGeneration": release["metadata"]["generation"],
    }]
    release["status"]["history"] = [{
        "status": "deployed", "chartName": "opennebula-csi", "chartVersion": candidate["chartVersion"],
        "version": 4, "configDigest": "sha256:" + "a" * 64,
    }]
    bundle["helmRelease"] = release
    containers = [{"name": name, "image": pin} for name, pin in node_pins.items()]
    containers[0]["env"] = copy.deepcopy(NODE_STRICT_ENV)
    containers[0]["args"] = ["--endpoint=$(CSI_ENDPOINT)", "--nodeid=$(NODE_ID)", "--v=3", "--vmodule=leaderelection=0"]
    template = {"spec": {"containers": containers, "serviceAccountName": NODE_ACCOUNT,
                         "tolerations": [{"operator": "Exists"}]}}
    bundle["daemonset"]["metadata"].update(name="opennebula-csi-node", namespace="kube-system")
    bundle["daemonset"]["spec"]["template"] = template
    revision = bundle["revisions"]["items"][0]
    revision["metadata"].update(name="opennebula-csi-node-ds-new", namespace="kube-system")
    revision["data"] = {"spec": {"template": {"$patch": "replace", **copy.deepcopy(template)}}}
    for pod in bundle["nodePods"]["items"]:
        pod["metadata"].update(name="plugin-" + pod["spec"]["nodeName"], namespace="kube-system")
        pod["spec"]["serviceAccountName"] = NODE_ACCOUNT
        pod["metadata"]["labels"]["app.kubernetes.io/component"] = "node"
        pod["metadata"]["labels"]["app.kubernetes.io/instance"] = "opennebula-csi"
        pod["spec"]["containers"] = copy.deepcopy(containers)
        pod["spec"]["containers"][0]["volumeMounts"] = [copy.deepcopy(NODE_CREDENTIAL_MOUNT)]
        pod["spec"]["volumes"] = [copy.deepcopy(NODE_CREDENTIAL_VOLUME)]
        pod["status"]["containerStatuses"] = [
            {"name": name, "ready": True, "imageID": pin} for name, pin in node_pins.items()
        ]
    bundle["cephfsNodeBindingAuthority"] = {
        "daemonSetUID": bundle["daemonset"]["metadata"]["uid"],
        "generation": bundle["daemonset"]["metadata"]["generation"],
        "revision": "ds-new", "serviceAccount": NODE_ACCOUNT, "serviceAccountUID": "fixture-node-account",
        "serviceAccountAutomount": None,
        "reads": {
            "get persistentvolumes": True, "list persistentvolumes": True, "get persistentvolumeclaims": True,
            "get nodes/0": True, "get nodes/1": True, "get nodes/2": True,
        },
    }
    for key, kind in (("controller", "StatefulSet"), ("inventory", "Deployment")):
        workload = bundle[key]
        workload.update(apiVersion="apps/v1", kind=kind)
        workload["metadata"].update(name="opennebula-csi-" + key, namespace="kube-system")
        workload["status"]["updatedReplicas"] = 1
        workload["spec"]["template"]["metadata"] = {"labels": {"app": key}}
    controller = bundle["controller"]
    controller_revision = "opennebula-csi-controller-current"
    controller["status"].update(currentRevision=controller_revision, updateRevision=controller_revision,
                                replicas=1, currentReplicas=1, availableReplicas=1)
    bundle["controlPods"]["items"][0]["metadata"]["name"] = "opennebula-csi-controller-0"
    inventory = bundle["inventory"]
    revision_key = "deployment.kubernetes.io/revision"
    inventory["metadata"]["annotations"] = {revision_key: "4"}
    rs = {
        "apiVersion": "apps/v1", "kind": "ReplicaSet",
        "metadata": {
            "namespace": "kube-system", "name": "opennebula-csi-inventory-current", "uid": "inventory-current",
            "annotations": {revision_key: "4"}, "ownerReferences": [control_owner(inventory)],
        },
        "spec": {"template": copy.deepcopy(inventory["spec"]["template"]),
                 "selector": {"matchLabels": {"app": "inventory", "pod-template-hash": "current"}}},
    }
    rs["spec"]["template"]["metadata"]["labels"]["pod-template-hash"] = "current"
    bundle["replicaSets"]["items"] = [rs]
    bundle["revisions"]["items"].append({
        "apiVersion": "apps/v1", "kind": "ControllerRevision",
        "metadata": {"namespace": "kube-system", "name": controller_revision, "uid": "controller-current", "ownerReferences": [control_owner(controller)]},
        "data": {"spec": {"template": {"$patch": "replace", **copy.deepcopy(controller["spec"]["template"])}}},
    })
    for pod, owner, component, labels in zip(bundle["controlPods"]["items"], (controller, rs), ("controller", "inventory-controller"),
                                             ({"controller-revision-hash": controller_revision}, {"pod-template-hash": "current"})):
        labels["app.kubernetes.io/component"] = component
        labels["app.kubernetes.io/instance"] = "opennebula-csi"
        pod["metadata"].update(namespace="kube-system", labels=labels, ownerReferences=[control_owner(owner)])
    bundle["candidateSHA256"] = hashlib.sha256(
        json.dumps(candidate, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return candidate, bundle


def control_owner(workload):
    return {"apiVersion": workload["apiVersion"], "kind": workload["kind"],
            **{key: workload["metadata"][key] for key in ("name", "uid")}, "controller": True}


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        digest = "registry/driver@sha256:" + "a" * 64
        self.candidate = {
            "sourceCommit": "b" * 40,
            "sourceTree": "c" * 40,
            "images": {"driver": digest},
            "clusterUIDs": {c: c for c in ("hpldb", "hplsvc", "bravo")},
            "nodeRevisions": {c: "ds-new" for c in ("hpldb", "hplsvc", "bravo")},
            "chartVersion": "0.6.0-rc.1",
            "quarantineExceptions": {c: [] for c in ("hpldb", "hplsvc", "bravo")},
        }
        owner = {"uid": "ds", "controller": True}

        def pod(n):
            return {
                "metadata": {
                    "uid": f"pod-{n}",
                    "labels": {"controller-revision-hash": "ds-new"},
                    "ownerReferences": [owner],
                },
                "spec": {
                    "nodeName": n,
                    "containers": [{"name": "driver", "image": digest}],
                },
                "status": {
                    "phase": "Running",
                    "conditions": [{"type": "Ready", "status": "True"}],
                    "containerStatuses": [
                        {"name": "driver", "ready": True, "imageID": digest}
                    ],
                },
            }

        workload = {
            "metadata": {"generation": 1},
            "spec": {"replicas": 1},
            "status": {"observedGeneration": 1, "readyReplicas": 1},
        }
        flux = {
            "metadata": {"generation": 1},
            "status": {
                "observedGeneration": 1,
                "conditions": [{"type": "Ready", "status": "True"}],
                "lastAttemptedRevision": "0.6.0-rc.1",
            },
        }
        controller = copy.deepcopy(workload)
        controller["metadata"]["uid"] = "controller"
        controller["spec"]["template"] = {
            "spec": {"containers": [{"name": "driver", "image": digest}]}
        }
        controller["status"]["updateRevision"] = "ds-new"
        inventory = copy.deepcopy(controller)
        inventory["metadata"]["uid"] = "inventory"
        inventory["status"]["updatedReplicas"] = 1
        controls = [pod("controller"), pod("inventory")]
        for idx, uid in enumerate(("controller", "inventory")):
            controls[idx]["metadata"]["ownerReferences"] = [
                {"uid": uid, "controller": True}
            ]
        self.bundle = {
            "cluster": "hpldb",
            "clusterUID": "hpldb",
            "kubernetesVersion": "v1.36.2",
            "daemonset": {
                "metadata": {"uid": "ds", "name": "node", "generation": 1},
                "spec": {"updateStrategy": {"type": "OnDelete"}},
                "status": dict(
                    observedGeneration=1,
                    desiredNumberScheduled=3,
                    updatedNumberScheduled=3,
                    numberReady=3,
                    numberAvailable=3,
                ),
            },
            "revisions": {
                "items": [
                    {"metadata": {"name": "node-ds-new", "ownerReferences": [owner]}}
                ]
            },
            "nodePods": {"items": [pod(str(i)) for i in range(3)]},
            "controlPods": {"items": controls},
            "controller": controller,
            "inventory": inventory,
            "replicaSets": {"items": []},
            "helmRelease": flux,
            "kustomization": flux,
            "registrationVerified": True,
            "readWriteVerified": True,
            "quarantineExceptions": [],
        }
        self.bundle["capturedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
        self.bundle["candidateSHA256"] = hashlib.sha256(
            json.dumps(self.candidate, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()

    def test_collect_uses_target_wrapper_and_real_workload_names(self):
        calls = []

        def output(command, **kwargs):
            calls.append(command)
            return json.dumps(
                {
                    "metadata": {"uid": "hpldb"},
                    "serverVersion": {"gitVersion": "v1.36.2"},
                }
            )

        with patch("upgrade_evidence.subprocess.check_output", side_effect=output):
            readback = collect("hpldb", self.candidate)
        self.assertEqual(readback["candidateSHA256"], self.bundle["candidateSHA256"])
        self.assertTrue(all(c[:4] == ["rtk", "proxy", "kc", "hpldb"] for c in calls))
        self.assertTrue(any("opennebula-csi-inventory" in c for c in calls))
        self.assertTrue(any("infra-opennebula-csi" in c for c in calls))
        self.assertFalse(any("secrets" in c for c in calls))

    def test_cli_consumes_serialized_realistic_revision_and_owners(self):
        with tempfile.TemporaryDirectory() as tmp:
            c = Path(tmp) / "candidate.json"
            b = Path(tmp) / "bundle.json"
            c.write_text(json.dumps(self.candidate))
            b.write_text(json.dumps(self.bundle))
            command = [
                sys.executable,
                str(Path(__file__).with_name("upgrade_evidence.py")),
                "check",
                "--candidate",
                str(c),
                "--evidence",
                str(b),
            ]
            result = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.bundle["controlPods"]["items"][0]["metadata"]["ownerReferences"][0][
                "uid"
            ] = "job"
            b.write_text(json.dumps(self.bundle))
            self.assertNotEqual(
                subprocess.run(command, capture_output=True).returncode, 0
            )

    def test_exact_candidate_accepted(self):
        self.assertTrue(evaluate(self.bundle, self.candidate)["ready"])

    def test_rc1_operational_cli_is_limited_to_hpldb(self):
        from upgrade_evidence import main

        candidate, _ = rc1_evidence(self.candidate, self.bundle)
        bundle = copy.deepcopy(self.bundle)
        bundle.update(cluster="hplsvc", clusterUID=candidate["clusterUIDs"]["hplsvc"])
        bundle["helmRelease"]["status"]["lastAttemptedRevision"] = candidate["chartVersion"]
        bundle["candidateSHA256"] = hashlib.sha256(
            json.dumps(candidate, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            candidate_path = Path(directory) / "candidate.json"
            evidence_path = Path(directory) / "readback.json"
            candidate_path.write_text(json.dumps(candidate))
            evidence_path.write_text(json.dumps(bundle))
            for args in (
                ["check", "--evidence", str(evidence_path)],
                *(["collect", "--context", context] for context in ("hplsvc", "bravo")),
            ):
                with (
                    self.subTest(args=args),
                    patch("sys.argv", ["upgrade_evidence.py", *args, "--candidate", str(candidate_path)]),
                    patch("upgrade_evidence.subprocess.check_output") as live_read,
                ):
                    with self.assertRaisesRegex(ValueError, "7.4.2 RC1 supervised rollout requires hpldb"):
                        main()
                    live_read.assert_not_called()

    def test_non_lab_readback_refuses_terminating_flux_objects(self):
        for kind in ("helmRelease", "kustomization"):
            with self.subTest(kind=kind):
                bundle = copy.deepcopy(self.bundle)
                bundle[kind]["metadata"]["deletionTimestamp"] = bundle["capturedAt"]
                with self.assertRaisesRegex(ValueError, "Flux objects not Ready at current generation"):
                    evaluate(bundle, self.candidate)

    def test_hpldb_rejects_other_prereleases_even_with_matching_readback(self):
        for version in ("0.6.0-rc.4", "0.6.0-rc.1.one.7.4.3"):
            with self.subTest(version=version):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                candidate["chartVersion"] = version
                bundle["helmRelease"]["status"]["lastAttemptedRevision"] = version
                bundle["candidateSHA256"] = hashlib.sha256(
                    json.dumps(candidate, sort_keys=True, separators=(",", ":")).encode()
                ).hexdigest()
                with self.assertRaisesRegex(ValueError, "requires the exact supervised hpldb rollout"):
                    evaluate(bundle, candidate)

    def test_hpldb_rc1_readback_requires_a_complete_ready_node_census(self):
        for scenario, message in (
            ("missing", "incomplete Node census"),
            ("partial", "incomplete Node census"),
            ("wrong node", "cannot verify peer Node 2"),
            ("NotReady", "peer Node 2 is not Ready"),
            ("unlabeled", "Node 2 system datastore topology is unverified"),
            ("conflicted", "Node 2 system datastore topology is unverified"),
        ):
            with self.subTest(scenario=scenario):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                census = bundle["nodeCensus"]
                if scenario == "missing":
                    del bundle["nodeCensus"]
                elif scenario == "partial":
                    census["metadata"]["continue"] = "another-page"
                elif scenario == "wrong node":
                    census["items"][2]["metadata"]["name"] = "other"
                elif scenario == "unlabeled":
                    del census["items"][2]["metadata"]["labels"]
                elif scenario == "conflicted":
                    census["items"][2]["metadata"]["labels"]["topology.opennebula.sparkaiur.io/system-ds-conflict"] = "true"
                else:
                    census["items"][2]["status"]["conditions"][0]["status"] = "False"
                with self.assertRaisesRegex(ValueError, message):
                    evaluate(bundle, candidate)

    def test_hpldb_rc1_readback_requires_strict_node_topology_configuration(self):
        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        bundle["helmRelease"]["spec"]["values"]["node"]["requireTopology"] = False
        with self.assertRaisesRegex(ValueError, "must declare node.requireTopology"):
            evaluate(bundle, candidate)
        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        for entry in bundle["nodePods"]["items"][0]["spec"]["containers"][0]["env"]:
            if entry["name"] == "ONE_CSI_NODE_REQUIRE_TOPOLOGY":
                entry["value"] = "false"
        with self.assertRaisesRegex(ValueError, "requires literal ONE_CSI_NODE_REQUIRE_TOPOLOGY=true"):
            evaluate(bundle, candidate)

    def test_hpldb_rc1_readback_requires_explicit_webhook_disable(self):
        for enabled in (None, True, "false"):
            with self.subTest(enabled=enabled):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                webhook = bundle["helmRelease"]["spec"]["values"]["driver"]["lastNodePreference"]["webhook"]
                if enabled is None:
                    del webhook["enabled"]
                else:
                    webhook["enabled"] = enabled
                with self.assertRaisesRegex(ValueError, r"must declare driver\.lastNodePreference\.webhook\.enabled: false"):
                    evaluate(bundle, candidate)

    def test_hpldb_rc1_readback_requires_blocking_preflight_with_reviewed_inputs(self):
        for field, override, error in (
            ("upgrade", {"disableHooks": True}, "must run upgrade hooks"),
            ("install", {"disableHooks": True}, "must run install hooks"),
            ("image", {"digest": ""}, "planned workload image pin differs for opennebula-csi"),
            ("preflight", {"enabled": False}, "explicitly enable blocking preflight"),
            ("preflight", {"failReleaseOnError": False}, "explicitly enable blocking preflight"),
            ("preflight", {"image": {"tag": "mutable"}}, "reviewed candidate image digest"),
            ("preflight", {"image": {"digest": "sha256:" + "b" * 64}}, "reviewed candidate image digest"),
            ("preflight", {"datastores": []}, "exact reviewed audit datastore scope"),
            ("preflight", {"datastores": [42]}, "exact reviewed audit datastore scope"),
            ("preflight", {"datastores": [21, 42, 63, 84, 105, 126, 42]}, "exact reviewed audit datastore scope"),
            ("preflight", {"datastores": [21, 42, 63, 84, 105, 126, 64]}, "exact reviewed audit datastore scope"),
            ("driver", {"cephBridgeIdentities": {}}, "requires the reviewed inline Ceph bridge policy"),
            ("driver", {"cephBridgeIdentities": {"version": 1, "datastores": []}},
             "must audit every explicitly bound bridge datastore"),
            ("driver", {"cephBridgeIdentities": {"version": 1, "datastores": [{"datastoreID": 64}]}},
             "must audit every explicitly bound bridge datastore"),
            ("driver", {"cephBridgeIdentities": {"version": 1, "datastores": [{"datastoreID": 42}]}},
             "bridge policy differs from private review"),
            ("driver", {"env": [{"name": "ONE_CSI_CEPH_BRIDGE_IDENTITIES", "value": ""}]},
             "use the chart settings for bridge policy and topology"),
        ):
            with self.subTest(field=field, override=override):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                spec = bundle["helmRelease"]["spec"]
                if field in ("install", "upgrade"):
                    spec[field] = override
                else:
                    spec["values"][field].update(override)
                with self.assertRaisesRegex(ValueError, error):
                    evaluate(bundle, candidate)

        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        spec = bundle["helmRelease"]["spec"]
        spec["values"]["preflight"]["image"] = {"repository": "mirror/driver", "digest": "sha256:" + "a" * 64}
        spec["valuesFrom"] = []
        self.assertTrue(evaluate(bundle, candidate))

    def test_hpldb_readback_rejects_external_helm_values(self):
        for override, error in (
            ({"valuesFrom": [{"kind": "ConfigMap", "name": "fixture", "targetPath": "preflight.enabled"}]},
             "must use inline Helm values"),
            ({"upgrade": {"preserveValues": True}}, "must not preserve prior release values"),
            ({"chart": {"spec": {"chart": "opennebula-csi", "version": "0.6.0-rc.1.one.7.4.2",
                                 "valuesFiles": ["alternate.yaml"]}}}, "must reference the staged RC1 HelmChart"),
        ):
            with self.subTest(override=override):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                bundle["helmRelease"]["spec"].update(override)
                with self.assertRaisesRegex(ValueError, error):
                    evaluate(bundle, candidate)

    def test_hpldb_readback_requires_reconcilable_pinned_pages_archive(self):
        for path, value, error in (
            (("helmChart", "status", "artifact", "digest"), "sha256:" + "5" * 64, "differs from the protected release archive"),
            (("helmChart", "status", "artifact", "revision"), "0.6.0-rc.4", "differs from the protected release archive"),
            (("helmChart", "status", "artifact", "path"), "", "differs from the protected release archive"),
            (("helmChart", "spec", "suspend"), True, "must reconcile the approved Pages archive"),
            (("helmChart", "spec", "valuesFiles"), ["alternate.yaml"], "with default values"),
            (("helmChart", "spec", "chart"), "./other.tgz", "must reconcile the approved Pages archive"),
            (("helmChart", "spec", "reconcileStrategy"), "Revision", "must reconcile the approved Pages archive"),
            (("helmChart", "spec", "sourceRef", "name"), "other", "must reconcile the approved Pages archive"),
            (("helmChart", "metadata", "generation"), 2, "HelmChart observed generation is unverified"),
            (("helmChart", "status", "conditions", 0, "observedGeneration"), 2, "HelmChart readiness is unverified"),
            (("helmChart", "status", "conditions"), [
                {"type": "Ready", "status": "True", "observedGeneration": 1},
                {"type": "Reconciling", "status": "True", "observedGeneration": 2},
            ], "HelmChart readiness is unverified"),
            (("gitRepository", "spec", "url"), "https://other.invalid/charts/", "approved Pages source"),
            (("gitRepository", "spec", "suspend"), True, "approved Pages source"),
            (("gitRepository", "spec", "ref", "commit"), "8" * 40, "approved Pages source"),
            (("gitRepository", "spec", "ignore"), "charts/", "must use a plain Pages checkout"),
            (("gitRepository", "spec", "include"), [{"repository": {"name": "other"}}], "must use a plain Pages checkout"),
            (("gitRepository", "spec", "sparseCheckout"), ["docs"], "must use a plain Pages checkout"),
            (("gitRepository", "spec", "recurseSubmodules"), True, "must use a plain Pages checkout"),
            (("gitRepository", "status", "observedIgnore"), "charts/", "must use a plain Pages checkout"),
            (("gitRepository", "status", "observedSparseCheckout"), ["docs"], "must use a plain Pages checkout"),
            (("gitRepository", "status", "observedInclude"), [{"repository": {"name": "other"}}], "must use a plain Pages checkout"),
            (("gitRepository", "status", "includedArtifacts"), [{"revision": "other"}], "must use a plain Pages checkout"),
            (("gitRepository", "status", "observedRecurseSubmodules"), True, "must use a plain Pages checkout"),
            (("gitRepository", "status", "artifact", "revision"), "gh-pages@sha1:" + "8" * 40, "source revision differs"),
            (("helmChart", "status", "observedSourceArtifactRevision"), "gh-pages@sha1:" + "8" * 40, "source revision differs"),
            (("gitRepository", "metadata", "name"), "other", "GitRepository identity is unverified"),
            (("gitRepository", "metadata", "generation"), 2, "GitRepository observed generation is unverified"),
        ):
            with self.subTest(path=path):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                target = bundle["chartSource"]
                for key in path[:-1]:
                    target = target[key]
                target[path[-1]] = value
                with self.assertRaisesRegex(ValueError, error):
                    evaluate(bundle, candidate)
        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        repository = bundle["chartSource"]["gitRepository"]
        repository["spec"].update(ignore="", include=[], sparseCheckout=[], recurseSubmodules=False)
        repository["status"].update(observedIgnore="", observedInclude=[], includedArtifacts=[],
                                    observedSparseCheckout=[], observedRecurseSubmodules=False)
        self.assertTrue(evaluate(bundle, candidate))
        del bundle["chartSource"]
        with self.assertRaisesRegex(ValueError, "staged chart source evidence is missing"):
            evaluate(bundle, candidate)

    def test_hpldb_readback_requires_non_mutating_failure_policy(self):
        for action, change, error in (
            ("install", {"strategy": {"name": "RetryOnFailure"}}, "strategy must be explicit"),
            ("upgrade", {"remediation": {"retries": 1, "remediateLastFailure": False}}, "automatic remediation enabled"),
            ("install", {"remediation": {"retries": 0, "remediateLastFailure": True}}, "automatic remediation enabled"),
            ("upgrade", {"remediation": {"retries": 0, "remediateLastFailure": False, "strategy": "uninstall"}},
             "must prohibit uninstall remediation and force"),
            ("install", {"disableWait": True}, "wait disabled"),
            ("upgrade", {"disableWaitForJobs": True}, "wait disabled"),
            ("upgrade", {"cleanupOnFail": True}, "failed resources would be removed"),
            ("upgrade", {"force": True}, "must prohibit uninstall remediation and force"),
        ):
            with self.subTest(action=action, change=change):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                bundle["helmRelease"]["spec"][action].update(change)
                with self.assertRaisesRegex(ValueError, error):
                    evaluate(bundle, candidate)

    def test_hpldb_planned_images_match_rendered_workload_pins(self):
        from upgrade_evidence import control_workload_images, rc1_node_account, require_rc1_desired_release

        for scenario, rejected in (
            ("approved", None),
            ("driver repository differs", "opennebula-csi"),
            ("sidecar defaults to tag", "csi-node-driver-registrar"),
            ("liveness repository differs", "liveness-probe"),
            ("missing explicit liveness repository", None),
            ("missing explicit driver repository", None),
            ("snapshotter defaults to enabled", None),
            ("snapshotter explicitly enabled with direct pin", None),
        ):
            with self.subTest(scenario=scenario):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                release = bundle["helmRelease"]
                values = release["spec"]["values"]
                values["credentials"] = {"existingSecret": {"name": "fixture-opennebula"}}
                snapshotter_pin = "registry/snapshotter@sha256:" + "7" * 64
                candidate["images"]["csi-snapshotter"] = snapshotter_pin
                values["sidecarImages"]["snapshotter"] = {
                    "repository": "registry/snapshotter", "digest": "sha256:" + "7" * 64,
                }
                if scenario == "driver repository differs":
                    values["image"]["repository"] = "registry/other"
                elif scenario == "sidecar defaults to tag":
                    del values["sidecarImages"]["registrar"]
                elif scenario == "liveness repository differs":
                    values["sidecarImages"]["liveness"]["repository"] = "registry/other"
                elif scenario == "missing explicit liveness repository":
                    del values["sidecarImages"]["liveness"]["repository"]
                    candidate["images"]["liveness-probe"] = "registry.k8s.io/sig-storage/livenessprobe@sha256:" + "f" * 64
                elif scenario == "missing explicit driver repository":
                    del values["image"]["repository"]
                    for name in ("opennebula-csi", "inventory-controller"):
                        candidate["images"][name] = "nudevco/opennebula-csi@sha256:" + "a" * 64
                elif scenario == "snapshotter defaults to enabled":
                    del values["snapshotter"]
                    values.setdefault("featureGates", {})["cephfsSnapshots"] = True
                elif scenario == "snapshotter explicitly enabled with direct pin":
                    del values["sidecarImages"]["snapshotter"]
                    values["snapshotter"] = {"enabled": True, "image": snapshotter_pin}
                    values.setdefault("featureGates", {})["cephfsSnapshots"] = True
                rendered = subprocess.run(
                    ["helm", "template", "opennebula-csi", "helm/opennebula-csi", "-n", "kube-system", "-f", "-"],
                    input=json.dumps(values), text=True, capture_output=True, check=True,
                )
                workloads = {doc["kind"]: doc["spec"]["template"]["spec"]
                             for doc in yaml.safe_load_all(rendered.stdout) if doc
                             and doc["kind"] in ("StatefulSet", "DaemonSet", "Deployment")}
                for spec in workloads.values():
                    for container in spec["containers"]:
                        name, pin = container["name"], container["image"]
                        if name == rejected or (rejected == "opennebula-csi" and name == "inventory-controller"):
                            self.assertNotEqual(pin, candidate["images"].get(name))
                        else:
                            self.assertEqual(pin, candidate["images"][name])
                if rejected:
                    self.assertIn(rejected, {container["name"] for spec in workloads.values() for container in spec["containers"]})
                    with self.assertRaisesRegex(ValueError, f"planned workload image pin differs for {rejected}"):
                        require_rc1_desired_release(release, candidate)
                elif scenario.startswith("snapshotter"):
                    self.assertIn({"name": "csi-snapshotter", "image": snapshotter_pin},
                                  [{"name": c["name"], "image": c["image"]} for c in workloads["StatefulSet"]["containers"]])
                    with self.assertRaisesRegex(ValueError, "must declare snapshotter.enabled: false"):
                        require_rc1_desired_release(release, candidate)
                elif scenario.startswith("missing explicit"):
                    name = "liveness-probe" if "liveness" in scenario else "opennebula-csi"
                    with self.assertRaisesRegex(ValueError, f"planned workload image pin differs for {name}"):
                        require_rc1_desired_release(release, candidate)
                else:
                    self.assertNotIn("csi-snapshotter", {c["name"] for c in workloads["StatefulSet"]["containers"]})
                    require_rc1_desired_release(release, candidate)
                    self.assertEqual(rc1_node_account(workloads["DaemonSet"]), NODE_ACCOUNT)
                    for key, kind in (("controller", "StatefulSet"), ("inventory", "Deployment")):
                        control_workload_images({"spec": {"template": {"spec": workloads[kind]}}},
                                                key, candidate["images"], rc1=True)

    def test_hpldb_readback_requires_six_distinct_audit_ids_in_both_inputs(self):
        for audited in ([42], [21, 42, 63, 84, 105, "42"], [21, 42, 63, 84, 105, 126, 147]):
            with self.subTest(audited=audited):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                candidate["hpldbPreflightDatastores"] = audited
                bundle["helmRelease"]["spec"]["values"]["preflight"]["datastores"] = audited
                bundle["candidateSHA256"] = hashlib.sha256(
                    json.dumps(candidate, sort_keys=True, separators=(",", ":")).encode()
                ).hexdigest()
                with self.assertRaisesRegex(ValueError, "audit must contain six distinct datastore IDs"):
                    evaluate(bundle, candidate)

    def test_hpldb_rejects_an_unauthorized_flux_revision(self):
        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        bundle["helmRelease"]["status"]["history"][0]["chartVersion"] = "0.6.0-rc.4"
        with self.assertRaisesRegex(ValueError, "Flux chart version differs"):
            evaluate(bundle, candidate)

    def test_hpldb_rc1_readback_requires_single_controller(self):
        for scenario, message in (
            ("two desired", "one Ready CSI controller replica"),
            ("stale generation", "one Ready CSI controller replica"),
            ("missing counter", "one Ready CSI controller replica"),
            ("missing pod", "exactly one observed CSI controller Pod"),
            ("extra unlabeled pod", "exactly one observed CSI controller Pod"),
            ("foreign owner", "Pod identity or StatefulSet owner"),
            ("missing pod UID", "non-empty pod UIDs"),
            ("undeclared Helm value", "must declare controller.replicaCount"),
        ):
            with self.subTest(scenario=scenario):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                controller = bundle["controller"]
                pods = bundle["controlPods"]["items"]
                if scenario == "two desired":
                    controller["spec"]["replicas"] = 2
                    controller["status"].update(replicas=2, currentReplicas=2, updatedReplicas=2,
                                                readyReplicas=2, availableReplicas=2)
                    extra = copy.deepcopy(pods[0])
                    extra["metadata"].update(name="opennebula-csi-controller-1", uid="controller-extra")
                    pods.append(extra)
                elif scenario == "stale generation":
                    controller["metadata"]["generation"] += 1
                elif scenario == "missing counter":
                    del controller["status"]["availableReplicas"]
                elif scenario == "missing pod":
                    pods.pop(0)
                elif scenario == "extra unlabeled pod":
                    extra = copy.deepcopy(pods[0])
                    extra["metadata"].update(name="opennebula-csi-controller-1", uid="controller-extra", labels={})
                    pods.append(extra)
                elif scenario == "foreign owner":
                    pods[0]["metadata"]["ownerReferences"][0]["uid"] = "old-statefulset"
                elif scenario == "missing pod UID":
                    del pods[0]["metadata"]["uid"]
                else:
                    del bundle["helmRelease"]["spec"]["values"]["controller"]["replicaCount"]
                with self.assertRaisesRegex(ValueError, message):
                    evaluate(bundle, candidate)

    def test_hpldb_rejects_a_terminating_release_with_ready_history(self):
        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        bundle["helmRelease"]["metadata"]["deletionTimestamp"] = bundle["capturedAt"]
        with self.assertRaisesRegex(ValueError, "Flux objects not Ready at current generation"):
            evaluate(bundle, candidate)

    def test_hpldb_readback_rejects_terminating_node_rollout_objects(self):
        for name in ("node DaemonSet", "node ControllerRevision"):
            with self.subTest(name=name):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                resource = bundle["daemonset"] if name == "node DaemonSet" else bundle["revisions"]["items"][0]
                resource["metadata"]["deletionTimestamp"] = bundle["capturedAt"]
                with self.assertRaisesRegex(ValueError, f"{name} is terminating"):
                    evaluate(bundle, candidate)

    def test_hpldb_readback_rejects_a_newer_failed_attempt_with_the_same_values(self):
        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        self.assertTrue(evaluate(bundle, candidate)["ready"])
        history = bundle["helmRelease"]["status"]["history"]
        history.insert(0, dict(history[0], status="failed", version=5))
        with self.assertRaisesRegex(ValueError, "latest Helm history entry is not the deployed revision"):
            evaluate(bundle, candidate)

    def test_hpldb_readback_requires_exact_binding_policy(self):
        for scenario in ("missing proof", "wrong revision", "denied read", "denied node", "wrong node scope",
                         "missing pod env", "wrong pod account", "duplicate env"):
            with self.subTest(scenario=scenario):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                proof = bundle["cephfsNodeBindingAuthority"]
                pod = bundle["nodePods"]["items"][0]
                if scenario == "missing proof":
                    del bundle["cephfsNodeBindingAuthority"]
                elif scenario == "wrong revision":
                    proof["revision"] = "old"
                elif scenario == "denied read":
                    proof["reads"]["get persistentvolumeclaims"] = False
                elif scenario == "denied node":
                    proof["reads"]["get nodes/2"] = False
                elif scenario == "wrong node scope":
                    del proof["reads"]["get nodes/2"]
                    proof["reads"]["get nodes/other"] = True
                elif scenario == "wrong pod account":
                    pod["spec"]["serviceAccountName"] = "other"
                elif scenario == "duplicate env":
                    pod["spec"]["containers"][0]["env"].append(NODE_STRICT_ENV[0])
                else:
                    del pod["spec"]["containers"][0]["env"]
                with self.assertRaisesRegex(ValueError, "binding authority|binding reads|ServiceAccount|literal ONE_CSI"):
                    evaluate(bundle, candidate)

    def test_hpldb_readback_checks_node_credentials(self):
        for scenario, message in (
            ("disabled on account", "automount is disabled"),
            ("disabled on template", "automount is disabled"),
            ("disabled on pod", "automount is disabled"),
            ("wrong audience", "token projection"),
            ("missing ca", "projection is incomplete"),
            ("writable mount", "credential mount"),
            ("unprojected mount", "credential volume is not projected"),
            ("explicit pod override", None),
        ):
            with self.subTest(scenario=scenario):
                candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                template = bundle["daemonset"]["spec"]["template"]
                pods = bundle["nodePods"]["items"]
                pod = pods[0]["spec"]
                proof = bundle["cephfsNodeBindingAuthority"]
                if scenario in ("disabled on account", "explicit pod override"):
                    proof["serviceAccountAutomount"] = False
                if scenario in ("disabled on template", "explicit pod override"):
                    enabled = scenario == "explicit pod override"
                    template["spec"]["automountServiceAccountToken"] = enabled
                    bundle["revisions"]["items"][0]["data"]["spec"]["template"] = {"$patch": "replace", **copy.deepcopy(template)}
                    if enabled:
                        for item in pods:
                            item["spec"]["automountServiceAccountToken"] = True
                if scenario == "disabled on pod":
                    pod["automountServiceAccountToken"] = False
                if scenario == "wrong audience":
                    pod["volumes"][0]["projected"]["sources"][0]["serviceAccountToken"]["audience"] = "another-api"
                if scenario == "missing ca":
                    pod["volumes"][0]["projected"]["sources"].pop(1)
                if scenario == "writable mount":
                    pod["containers"][0]["volumeMounts"][0]["readOnly"] = False
                if scenario == "unprojected mount":
                    pod["volumes"][0] = {"name": NODE_CREDENTIAL_MOUNT["name"], "emptyDir": {}}
                if message:
                    with self.assertRaisesRegex(ValueError, message):
                        evaluate(bundle, candidate)
                else:
                    self.assertTrue(evaluate(bundle, candidate)["ready"])

    def test_hpldb_readback_binds_node_identity_to_its_own_node_name(self):
        for location in ("template", "pod"):
            for field, override, error in (
                ("args", ["--nodeid=1"], "chart-generated --nodeid argument"),
                ("args", ["-nodeid", "1"], "chart-generated --nodeid argument"),
                ("env", [{"name": "NODE_ID", "value": "1"}], "one NODE_ID from spec.nodeName"),
                ("env", [{"name": "NODE_ID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}],
                 "one NODE_ID from spec.nodeName"),
            ):
                with self.subTest(location=location, field=field, override=override):
                    candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                    if location == "template":
                        template = bundle["daemonset"]["spec"]["template"]
                        driver = template["spec"]["containers"][0]
                    else:
                        driver = bundle["nodePods"]["items"][0]["spec"]["containers"][0]
                    if field == "env":
                        driver[field] = [entry for entry in driver[field] if entry["name"] != "NODE_ID"]
                    driver[field].extend(override)
                    if location == "template":
                        bundle["revisions"]["items"][0]["data"]["spec"]["template"] = {
                            "$patch": "replace", **copy.deepcopy(template),
                        }
                    with self.assertRaisesRegex(ValueError, error):
                        evaluate(bundle, candidate)

    def test_hpldb_readback_requires_inventory_namespace_across_control_workloads(self):
        for index, key in enumerate(("controller", "inventory")):
            for location in ("template", "pod"):
                with self.subTest(workload=key, location=location):
                    candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                    if location == "template":
                        spec = bundle[key]["spec"]["template"]["spec"]
                    else:
                        spec = bundle["controlPods"]["items"][index]["spec"]
                    spec["containers"][0]["env"][0]["value"] = "other"
                    with self.assertRaisesRegex(ValueError, "requires literal ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE=kube-system"):
                        evaluate(bundle, candidate)

    def test_hpldb_readback_rejects_unverified_https_proxy_routing(self):
        for name in ("HTTPS_PROXY", "https_proxy"):
            for source in ({"value": ""}, {"value": "http://proxy.invalid:3128"},
                           {"valueFrom": {"configMapKeyRef": {"name": "routing", "key": "proxy"}}}):
                with self.subTest(name=name, source=source):
                    candidate, bundle = rc1_evidence(self.candidate, self.bundle)
                    env = bundle["nodePods"]["items"][0]["spec"]["containers"][0]["env"]
                    env.extend([{"name": name, **source}, {"name": "NO_PROXY", "value": "kubernetes.default.svc"}])
                    if source == {"value": ""}:
                        self.assertTrue(evaluate(bundle, candidate)["ready"])
                    else:
                        with self.assertRaisesRegex(ValueError, "Kubernetes HTTPS proxy routing is unverified"):
                            evaluate(bundle, candidate)

    def test_hpldb_ordinary_evidence_binds_live_cluster_and_revision(self):
        from contextlib import redirect_stdout
        from io import StringIO
        from upgrade_evidence import CSI_CONTROL_PODS, CSI_ROLLOUT_PODS, main

        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        def resource(kind, key, api_version="apps/v1"):
            return {"apiVersion": api_version, "kind": kind, **bundle[key]}

        responses = {
            NODE_ACCOUNT_QUERY: NODE_ACCOUNT_RESPONSE,
            ("get", "namespace", "kube-system"): {
                "apiVersion": "v1", "kind": "Namespace",
                "metadata": {"name": "kube-system", "uid": "fixture-lab-uid"},
            },
            ("version",): {"serverVersion": {"gitVersion": "v1.36.6"}},
            ("-n", "kube-system", "get", "daemonset", "opennebula-csi-node"): resource("DaemonSet", "daemonset"),
            ("-n", "kube-system", "get", "statefulset", "opennebula-csi-controller"): resource("StatefulSet", "controller"),
            ("-n", "kube-system", "get", "deployment", "opennebula-csi-inventory"): resource("Deployment", "inventory"),
            ("-n", "kube-system", "get", "controllerrevisions"): resource("ControllerRevisionList", "revisions"),
            ("-n", "kube-system", "get", "replicasets", "-l", "app.kubernetes.io/instance=opennebula-csi"): resource("ReplicaSetList", "replicaSets"),
            ("-n", "kube-system", "get", "pods", "-l", "app.kubernetes.io/instance=opennebula-csi,app.kubernetes.io/component=node"): resource("PodList", "nodePods", "v1"),
            ("-n", "kube-system", "get", "pods"): resource("PodList", "controlPods", "v1"),
            ("-n", "kube-system", "get", "helmrelease", "opennebula-csi"): resource("HelmRelease", "helmRelease", "helm.toolkit.fluxcd.io/v2"),
            RC1_CHART_QUERY: bundle["chartSource"]["helmChart"],
            RC1_REPOSITORY_QUERY: bundle["chartSource"]["gitRepository"],
            ("-n", "flux-system", "get", "kustomization", "infra-opennebula-csi"): resource("Kustomization", "kustomization", "kustomize.toolkit.fluxcd.io/v1"),
            ("get", "--raw", "/api/v1/nodes"): bundle["nodeCensus"],
        }
        seen = set()
        denied = False
        denied_node = False
        changed_account = False
        account_replaced = False
        queries = NODE_AUTH_QUERIES | {node_get_query(name) for name in ("0", "1", "2")}

        def output(command, **kwargs):
            nonlocal account_replaced
            self.assertEqual(command[:5], ["rtk", "proxy", "kc", "hpldb", "--request-timeout=15s"])
            if command[5:7] == ["auth", "can-i"]:
                query = tuple(command[5:])
                self.assertIn(query, queries)
                seen.add(query)
                if query == node_get_query("2"):
                    account_replaced = changed_account
                    if denied_node:
                        return "no\n"
                return "no\n" if denied and "--all-namespaces" in query else "yes\n"
            if tuple(command[5:]) == ("get", "--raw", "/api/v1/nodes"):
                query = tuple(command[5:])
                seen.add(query)
                return json.dumps(responses[query])
            self.assertEqual(command[-2:], ["-o", "json"])
            query = tuple(command[5:-2])
            seen.add(query)
            if query == CSI_CONTROL_PODS:
                return json.dumps(responses[CSI_ROLLOUT_PODS])
            if query == NODE_ACCOUNT_QUERY and account_replaced:
                changed = copy.deepcopy(NODE_ACCOUNT_RESPONSE)
                changed["metadata"]["uid"] = "new-node-account"
                return json.dumps(changed)
            return json.dumps(responses[query])

        with tempfile.TemporaryDirectory() as tmp:
            candidate_path = Path(tmp) / "candidate.json"
            candidate_path.write_text(json.dumps(candidate))
            argv = ["upgrade_evidence.py", "collect", "--context", "hpldb", "--candidate", str(candidate_path)]
            with (
                patch("sys.argv", argv),
                patch("upgrade_evidence.subprocess.check_output", side_effect=output),
                redirect_stdout(StringIO()) as stdout,
            ):
                main()
                observed = json.loads(stdout.getvalue())
                self.assertEqual(seen, set(responses) | queries)
                self.assertEqual(observed["cephfsNodeBindingAuthority"], bundle["cephfsNodeBindingAuthority"])
                self.assertEqual(observed["nodeCensus"], bundle["nodeCensus"])
                self.assertEqual(observed["chartSource"], bundle["chartSource"])
                seen.clear()
                native = collect("hpldb", candidate, native=True)
                self.assertNotIn("cephfsNodeBindingAuthority", native)
                self.assertNotIn("nodeCensus", native)
                self.assertNotIn("chartSource", native)
                self.assertEqual(seen, set(responses) - {
                    NODE_ACCOUNT_QUERY, ("get", "--raw", "/api/v1/nodes"), CSI_ROLLOUT_PODS,
                    RC1_CHART_QUERY, RC1_REPOSITORY_QUERY,
                } | {CSI_CONTROL_PODS})
                artifact = bundle["chartSource"]["helmChart"]["status"]["artifact"]
                artifact["digest"] = "sha256:" + "5" * 64
                with self.assertRaisesRegex(ValueError, "differs from the protected release archive"):
                    collect("hpldb", candidate)
                artifact["digest"] = "sha256:" + "6" * 64
                denied = True
                with self.assertRaisesRegex(ValueError, "denied get persistentvolumeclaims"):
                    collect("hpldb", candidate)
                denied = False
                denied_node = True
                with self.assertRaisesRegex(ValueError, "denied get nodes/2"):
                    collect("hpldb", candidate)
                denied_node = False
                changed_account = True
                with self.assertRaisesRegex(ValueError, "ServiceAccount changed during binding authority check"):
                    collect("hpldb", candidate)
                changed_account = account_replaced = False
                env = bundle["nodePods"]["items"][0]["spec"]["containers"][0]["env"]
                env.append({"name": "https_proxy", "value": "http://proxy.invalid:3128"})
                with self.assertRaisesRegex(ValueError, "Kubernetes HTTPS proxy routing is unverified"):
                    collect("hpldb", candidate)
                env.pop()
                self.assertEqual(observed["clusterUID"], "fixture-lab-uid")
                self.assertEqual(observed["candidateSHA256"], bundle["candidateSHA256"])
                self.assertFalse(observed["readWriteVerified"])
                self.assertFalse(observed["registrationVerified"])
                self.assertIsNone(observed["quarantineExceptions"])
                candidate["clusterUIDs"]["hpldb"] = "wrong-uid"
                with self.assertRaisesRegex(ValueError, "wrong live cluster"):
                    collect("hpldb", candidate)
                candidate["clusterUIDs"]["hpldb"] = "fixture-lab-uid"

        def bind(observation, frozen):
            observation["candidateSHA256"] = hashlib.sha256(
                json.dumps(frozen, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()

        observed.update(registrationVerified=True, readWriteVerified=True)
        unrecorded = copy.deepcopy(candidate)
        unrecorded["quarantineExceptions"]["hpldb"] = None
        bind(observed, unrecorded)
        with self.assertRaisesRegex(ValueError, "recorded quarantine inventories are required"):
            evaluate(observed, unrecorded)

        observed["quarantineExceptions"] = []
        bind(observed, candidate)
        typed_candidate = copy.deepcopy(candidate)
        typed_candidate["quarantineExceptions"]["hpldb"] = [{"value": True}]
        different = copy.deepcopy(observed)
        different["quarantineExceptions"] = [{"value": 1}]
        bind(different, typed_candidate)
        with self.assertRaisesRegex(ValueError, "quarantine exception inventory changed"):
            evaluate(different, typed_candidate)

        mixed_candidate = copy.deepcopy(candidate)
        mixed_candidate["images"]["inventory-controller"] = "registry/driver@sha256:" + "1" * 64
        mixed = copy.deepcopy(observed)
        set_control_pod_images(mixed, mixed_candidate["images"])
        bind(mixed, mixed_candidate)
        with self.assertRaisesRegex(ValueError, "must share the exact CSI driver image"):
            evaluate(mixed, mixed_candidate)

        self.assertEqual(evaluate(observed, candidate)["nodes"], ["0", "1", "2"])
        with self.assertRaisesRegex(ValueError, "unknown target"):
            evaluate(dict(observed, cluster="hplzdev"), candidate, stable=True)
        stale = copy.deepcopy(observed)
        stale["revisions"]["items"][0]["data"]["spec"]["template"]["spec"]["containers"].pop()
        with self.assertRaisesRegex(ValueError, "current daemonset template"):
            evaluate(stale, candidate)
        missing = copy.deepcopy(observed)
        missing["nodePods"]["items"][0]["spec"]["containers"].pop()
        missing["nodePods"]["items"][0]["status"]["containerStatuses"].pop()
        with self.assertRaisesRegex(ValueError, "node pod template"):
            evaluate(missing, candidate)
        for index, workload in enumerate(("controller", "inventory")):
            with self.subTest(workload=workload):
                latest = copy.deepcopy(observed)
                pod = latest["controlPods"]["items"][index]
                pod["metadata"]["deletionTimestamp"] = latest["capturedAt"]
                with self.assertRaisesRegex(ValueError, "pod terminating"):
                    evaluate(latest, candidate)
                del pod["metadata"]["deletionTimestamp"]
                pod["status"]["conditions"][0]["status"] = "False"
                with self.assertRaisesRegex(ValueError, "pod Ready condition is not True"):
                    evaluate(latest, candidate)
                pod["status"]["conditions"][0]["status"] = "True"
                pod["status"]["containerStatuses"].append({
                    "name": "unreported-sidecar", "imageID": candidate["images"]["driver"], "ready": True,
                })
                with self.assertRaisesRegex(ValueError, "pod container status coverage differs"):
                    evaluate(latest, candidate)

                latest = copy.deepcopy(observed)
                missing_container = "csi-attacher" if workload == "controller" else "inventory-controller"
                control_pod = latest["controlPods"]["items"][index]
                for container_set in (
                    latest[workload]["spec"]["template"]["spec"]["containers"],
                    control_pod["spec"]["containers"],
                    control_pod["status"]["containerStatuses"],
                ):
                    container_set[:] = [c for c in container_set if c["name"] != missing_container]
                with self.assertRaisesRegex(ValueError, f"required {workload} containers missing"):
                    evaluate(latest, candidate)

    def test_incomplete_and_wrong_identity_rejected(self):
        for field, value in [
            ("updatedNumberScheduled", 0),
            ("numberReady", 2),
            ("observedGeneration", 0),
        ]:
            b = copy.deepcopy(self.bundle)
            b["daemonset"]["status"][field] = value
            with self.assertRaises(ValueError):
                evaluate(b, self.candidate)
        b = copy.deepcopy(self.bundle)
        b["nodePods"]["items"][0]["status"]["containerStatuses"][0]["imageID"] = "old"
        with self.assertRaises(ValueError):
            evaluate(b, self.candidate)

    def test_missing_native_and_short_observation_rejected(self):
        with self.assertRaises((KeyError, ValueError)):
            validate_receipt({}, self.candidate)
        r = {
            "kind": "OpenNebulaNativeQualification/v1",
            "sourceCommit": self.candidate["sourceCommit"],
            "sourceTree": self.candidate["sourceTree"],
            "approval": {"operator": "operator", "changeReference": "change"},
            "images": self.candidate["images"],
            "candidateSHA256": hashlib.sha256(
                json.dumps(
                    self.candidate, sort_keys=True, separators=(",", ":")
                ).encode()
            ).hexdigest(),
            "providerVersion": "7.4.0",
            "clusters": {
                "hpldb": {
                    "result": "passed",
                    "observationStartedAt": "2026-01-01T00:00:00+00:00",
                    "observationEndedAt": "2026-01-01T01:00:00+00:00",
                }
            },
        }
        with self.assertRaisesRegex(ValueError, "24-hour"):
            validate_receipt(r, self.candidate)

    def test_drain_expiry_and_candidate_binding(self):
        now = dt.datetime.now(dt.timezone.utc)
        proof = {
            "remainingFuseMounts": [],
            "remainingFuseProcesses": [],
            "command": "nsenter read-only inspection",
            "outputSHA256": "c" * 64,
            "namespaceIDs": ["mnt:1"],
        }
        r = {
            "kind": "OpenNebulaFuseDrain/v1",
            "cluster": "hpldb",
            "clusterUID": "hpldb",
            "node": "node",
            "nodePodUID": "uid",
            "candidateSHA256": hashlib.sha256(
                json.dumps(
                    self.candidate, sort_keys=True, separators=(",", ":")
                ).encode()
            ).hexdigest(),
            "verifiedAt": now.isoformat(),
            "operatorApproval": "replace hpldb/node/uid",
            "inspections": {
                k: proof
                for k in (
                    "hostMountNamespace",
                    "pluginMountNamespace",
                    "consumerMountNamespaces",
                )
            },
            "kernelMountsPreserved": True,
            "vmAttachmentsPreserved": True,
            "consumerPods": [],
        }
        self.assertTrue(validate_drain(r, self.candidate, "hpldb", "node", "uid", now))
        with self.assertRaisesRegex(ValueError, "expired"):
            validate_drain(
                r, self.candidate, "hpldb", "node", "uid", now + dt.timedelta(minutes=6)
            )
        r["inspections"]["hostMountNamespace"]["remainingFuseProcesses"] = [123]
        with self.assertRaisesRegex(ValueError, "remain"):
            validate_drain(r, self.candidate, "hpldb", "node", "uid", now)


class SupervisionTest(unittest.TestCase):
    setUp = EvidenceTest.setUp

    def test_live_rejects_missing_status_uncordoned_and_uid_change(self):
        from supervise_rollout import validate_live, replacement_ready

        ds = copy.deepcopy(self.bundle["daemonset"])
        ds["metadata"]["resourceVersion"] = "1"
        ds["spec"]["template"] = {
            "spec": {
                "containers": [
                    {"name": "driver", "image": self.candidate["images"]["driver"]}
                ]
            }
        }
        pods = copy.deepcopy(self.bundle["nodePods"]["items"])
        for i, p in enumerate(pods):
            p["metadata"]["uid"] = str(i)
            p["metadata"]["labels"]["controller-revision-hash"] = "old"
            p["status"]["conditions"] = [{"type": "Ready", "status": "True"}]
        node = {
            "metadata": {"name": "0", "uid": "nodeuid"},
            "spec": {"unschedulable": True},
            "status": {"conditions": [{"type": "Ready", "status": "True"}]},
        }
        receipt = {"nodeUID": "nodeuid", "node": "0", "nodePodUID": "0"}
        self.assertEqual(
            validate_live(ds, pods, node, receipt, self.candidate, "hpldb")["metadata"][
                "uid"
            ],
            "0",
        )
        node["spec"]["unschedulable"] = False
        with self.assertRaisesRegex(ValueError, "cordoned"):
            validate_live(ds, pods, node, receipt, self.candidate, "hpldb")
        node["spec"]["unschedulable"] = True
        pods[1]["status"]["containerStatuses"] = []
        with self.assertRaisesRegex(ValueError, "incomplete"):
            validate_live(ds, pods, node, receipt, self.candidate, "hpldb")
        with self.assertRaisesRegex(ValueError, "old node pod remains"):
            replacement_ready(pods, "0", "ds", "0", "ds-new", self.candidate)

    def test_dry_run_rechecks_live_state_and_never_deletes(self):
        import io
        from contextlib import redirect_stdout
        from supervise_rollout import main

        candidate = dict(self.candidate, chartVersion="0.6.0-rc.4")
        ds = copy.deepcopy(self.bundle["daemonset"])
        ds["metadata"]["resourceVersion"] = "1"
        ds["spec"]["template"] = {
            "spec": {
                "containers": [
                    {"name": "driver", "image": self.candidate["images"]["driver"]}
                ]
            }
        }
        pods = copy.deepcopy(self.bundle["nodePods"]["items"])
        for i, p in enumerate(pods):
            p["metadata"].update(uid=str(i), name="plugin-" + str(i))
            p["metadata"]["labels"]["controller-revision-hash"] = "old"
            p["status"]["conditions"] = [{"type": "Ready", "status": "True"}]
        pods[0]["metadata"]["labels"] = {}
        node = {
            "metadata": {"uid": "nodeuid", "name": "0"},
            "spec": {"unschedulable": True},
            "status": {"conditions": [{"type": "Ready", "status": "True"}]},
        }
        proof = {
            "remainingFuseMounts": [],
            "remainingFuseProcesses": [],
            "command": "inspection",
            "outputSHA256": "c" * 64,
            "namespaceIDs": [4026531840],
        }
        receipt = {
            "kind": "OpenNebulaFuseDrain/v1",
            "cluster": "hpldb",
            "clusterUID": "hpldb",
            "node": "0",
            "nodeUID": "nodeuid",
            "nodePodUID": "0",
            "candidateSHA256": hashlib.sha256(
                json.dumps(candidate, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest(),
            "verifiedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
            "operatorApproval": "replace hpldb/0/0",
            "inspections": {
                k: proof
                for k in (
                    "hostMountNamespace",
                    "pluginMountNamespace",
                    "consumerMountNamespaces",
                )
            },
            "kernelMountsPreserved": True,
            "vmAttachmentsPreserved": True,
            "consumerPods": [],
        }
        calls = []
        live_pin = ">=0.6.0-rc.1 <0.6.0"
        live_revision = "0.6.0-rc.4"
        deployed_versions = ["0.6.0-rc.4"]
        resolved_version = "0.6.0-rc.4"
        chart_drift = ""
        source_ref = {"kind": "HelmRepository", "name": "opennebula-csi-candidates"}

        def output(command, **kwargs):
            calls.append(command)
            if "ns" in command:
                return json.dumps({"metadata": {"uid": "hpldb"}})
            if "ds" in command:
                return json.dumps(ds)
            if "node" in command:
                return json.dumps(node)
            if "helmrelease" in command:
                return json.dumps({
                    "kind": "HelmRelease",
                    "metadata": {"name": "opennebula-csi", "namespace": "kube-system", "generation": 5},
                    "spec": {"chart": {"spec": {"chart": "opennebula-csi", "version": live_pin, "sourceRef": source_ref}}},
                    "status": {
                        "helmChart": "kube-system/kube-system-opennebula-csi",
                        "observedGeneration": 4 if chart_drift == "release generation" else 5,
                        "lastAttemptedRevision": (
                            "0.6.0-rc.1.one.7.4.2" if chart_drift == "attempted RC1" else live_revision
                        ),
                        "lastAttemptedConfigDigest": "sha256:" + ("b" if chart_drift == "failed preflight" else "a") * 64,
                        "conditions": [{
                            "type": "Ready", "status": "False" if chart_drift == "failed preflight" else "True",
                            "reason": "UpgradeFailed" if chart_drift == "failed preflight" else "UpgradeSucceeded",
                            "observedGeneration": 5,
                        }],
                        "history": [
                            {"status": "deployed", "chartName": "opennebula-csi", "chartVersion": version,
                             "version": index, "configDigest": "sha256:" + "a" * 64}
                            for index, version in enumerate(deployed_versions, start=2)
                        ] + [
                            {"status": "failed", "chartName": "opennebula-csi", "chartVersion": live_revision,
                             "version": 10 if chart_drift == "newer failed revision" else 1,
                             "configDigest": "sha256:" + "a" * 64}
                        ],
                    },
                })
            if "helmcharts.source.toolkit.fluxcd.io" in command:
                return json.dumps({
                    "kind": "HelmChart",
                    "metadata": {"namespace": "kube-system", "name": "kube-system-opennebula-csi", "generation": 6},
                    "spec": {
                        "chart": "opennebula-csi",
                        "version": "0.6.0-rc.4" if chart_drift == "chart constraint" else live_pin,
                        "sourceRef": dict(source_ref, name="stale") if chart_drift == "source" else source_ref,
                    },
                    "status": {
                        "observedGeneration": 5 if chart_drift == "chart generation" else 6,
                        "observedSourceArtifactRevision": "sha256:stale" if chart_drift == "artifact" else "sha256:current",
                        "artifact": {"revision": resolved_version},
                        "conditions": [{"type": "Ready", "status": "True"}],
                    },
                })
            if "helmrepositories.source.toolkit.fluxcd.io" in command:
                return json.dumps({
                    "kind": "HelmRepository",
                    "metadata": {"namespace": "kube-system", "name": source_ref["name"], "generation": 2},
                    "status": {
                        "observedGeneration": 2, "artifact": {"revision": "sha256:current"},
                        "conditions": [{"type": "Ready", "status": "True"}],
                    },
                })
            if "pod" in command:
                return json.dumps(pods[0])
            return json.dumps({"items": pods})

        with tempfile.TemporaryDirectory() as tmp:
            c = Path(tmp) / "c.json"
            r = Path(tmp) / "r.json"
            c.write_text(json.dumps(candidate))
            r.write_text(json.dumps(receipt))
            argv = [
                "supervise_rollout.py",
                "--context",
                "hpldb",
                "--node",
                "0",
                "--candidate",
                str(c),
                "--drain",
                str(r),
            ]
            with (
                patch("sys.argv", argv),
                patch("supervise_rollout.subprocess.check_output", side_effect=output),
                patch("supervise_rollout.subprocess.run") as mutate,
                redirect_stdout(io.StringIO()) as out,
            ):
                main()
                mutate.assert_not_called()
                self.assertFalse(json.loads(out.getvalue())["executed"])
            self.assertEqual(sum("ds" in command for command in calls), 2)
            self.assertTrue(
                all("--request-timeout=15s" in command for command in calls)
            )
            calls.clear()
            live_pin = "0.6.0-rc.4"
            with (
                patch("sys.argv", argv),
                patch("supervise_rollout.subprocess.check_output", side_effect=output),
                patch("supervise_rollout.subprocess.run") as mutate,
                redirect_stdout(io.StringIO()) as out,
            ):
                main()
                mutate.assert_not_called()
                self.assertFalse(json.loads(out.getvalue())["executed"])
            self.assertFalse(any(
                arg.startswith(("helmcharts.", "helmrepositories.")) for command in calls for arg in command
            ))
            rc1 = "0.6.0-rc.1.one.7.4.2"
            for live_pin, deployed_versions, resolved_version, chart_drift, message in (
                ("0.6.0-rc.4", [rc1], rc1, "", "requires the exact supervised hpldb rollout"),
                (rc1, ["0.6.0-rc.4"], rc1, "", "requires the exact supervised hpldb rollout"),
                (f">={rc1} <={rc1}", ["0.6.0-rc.4"], rc1, "", "requires the exact supervised hpldb rollout"),
                ("0.6.0-rc.3", ["0.6.0-rc.4"], "0.6.0-rc.3", "", "Flux chart version differs"),
                ("0.6.0-rc.4", ["0.6.0-rc.4"], rc1, "release generation", "current Flux HelmRelease generation"),
                ("0.6.0-rc.4", ["0.6.0-rc.4"], rc1, "attempted RC1", "attempted chart revision differs"),
                (">=0.6.0-rc.1 <0.6.0", ["0.6.0-rc.4"], "0.6.0-rc.4", "attempted RC1", "attempted chart revision differs"),
                ("0.6.0-rc.4", ["0.6.0-rc.4"], "0.6.0-rc.4", "failed preflight", "attempted configuration differs"),
                (">=0.6.0-rc.1 <0.6.0", ["0.6.0-rc.4"], "0.6.0-rc.4", "newer failed revision", "latest Helm history entry"),
                (">=0.6.0-rc.1 <0.6.0", ["0.6.0-rc.4"], "0.6.0-rc.3", "", "differs from deployed Helm history"),
                ("0.6.0-rc.4", [], "0.6.0-rc.4", "", "deployed Helm chart is unverified"),
                ("0.6.0-rc.4", [rc1, "0.6.0-rc.4"], rc1, "", "deployed Helm chart is unverified"),
                *((">=0.6.0-rc.1 <0.6.0", ["0.6.0-rc.4"], "0.6.0-rc.4", drift, "current Flux")
                  for drift in ("release generation", "chart generation", "chart constraint", "source", "artifact")),
            ):
                for execute in ([], ["--execute"]):
                    with (
                        self.subTest(desired=live_pin, deployed=deployed_versions, execute=bool(execute)),
                        patch("sys.argv", argv + execute),
                        patch("supervise_rollout.subprocess.check_output", side_effect=output),
                        patch("supervise_rollout.subprocess.run") as mutate,
                        redirect_stdout(io.StringIO()) as out,
                    ):
                        with self.assertRaisesRegex(ValueError, message):
                            main()
                        mutate.assert_not_called()
                        self.assertEqual(out.getvalue(), "")

    def test_pre_activation_rejects_rc3_fio_attempts_and_unknown_owners(self):
        import io
        from types import SimpleNamespace
        from contextlib import redirect_stdout
        from supervise_rollout import main

        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        verified_at = dt.datetime.now(dt.timezone.utc)
        receipt = {
            "cluster": "hpldb", "clusterUID": candidate["clusterUIDs"]["hpldb"],
            "candidateSHA256": bundle["candidateSHA256"],
            "verifiedAt": verified_at.isoformat(),
            "rc3InventoryFio": {
                "startsPrevented": True, "retryHoldsFrozen": True,
                "mountsAndProcessesClear": True, "reclaimInputsFrozen": True, "evidenceSHA256": "b" * 64,
            },
        }
        release = copy.deepcopy(bundle["helmRelease"])
        del release["spec"]["chartRef"]
        release["spec"]["chart"] = {"spec": {"chart": "opennebula-csi", "version": "0.6.0-rc.3"}}
        release["spec"]["valuesFrom"] = [{"kind": "ConfigMap", "name": "chart-settings"}]
        release["status"]["history"][0]["chartVersion"] = "0.6.0-rc.3"
        release["status"]["lastAttemptedRevision"] = "0.6.0-rc.3"
        inventory = {
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "opennebula-csi-inventory", "namespace": "kube-system",
                         "uid": "rc3-inventory", "generation": 4, "resourceVersion": "800"},
            "spec": {"replicas": 0}, "status": {"observedGeneration": 4},
        }
        with tempfile.TemporaryDirectory() as tmp:
            c, r, planned = (Path(tmp) / name for name in ("candidate.json", "drain.json", "planned-release.json"))
            c.write_text(json.dumps(candidate))
            r.write_text(json.dumps(receipt))
            argv = ["supervise_rollout.py", "--context", "hpldb", "--check-inventory-fio",
                    "--candidate", str(c), "--drain", str(r)]
            with patch("sys.argv", argv), patch("supervise_rollout.subprocess.check_output") as read:
                with self.assertRaisesRegex(ValueError, "requires --planned-release"):
                    main()
                read.assert_not_called()
            argv += ["--planned-release", str(planned)]
            for path, value, error in (
                (("kind",), "ConfigMap", "unexpected hpldb HelmRelease identity"),
                (("metadata", "name"), "other", "unexpected hpldb HelmRelease identity"),
                (("metadata", "namespace"), "other", "unexpected hpldb HelmRelease identity"),
                (("spec", "chartRef", "name"), "other", "must reference the staged RC1 HelmChart"),
                (("spec", "chartRef", "namespace"), "kube-system", "must reference the staged RC1 HelmChart"),
                (("spec", "chart"), {"spec": {"version": "0.6.0-rc.4"}}, "must reference the staged RC1 HelmChart"),
                (("spec", "targetNamespace"), "other", "must preserve release name"),
                (("spec", "targetNamespace"), "kube-system", "must preserve release name"),
                (("spec", "storageNamespace"), "other", "must preserve release name"),
                (("spec", "releaseName"), "other", "must preserve release name"),
                (("spec", "kubeConfig"), {"secretRef": {"name": "other"}}, "must deploy locally"),
                (("spec", "postRenderers"), [{"kustomize": {"patches": []}}], "without post-renderers"),
                (("spec", "values", "nameOverride"), "other", "must preserve chart workload names"),
                (("spec", "values", "fullnameOverride"), "other", "must preserve chart workload names"),
                (("spec", "values", "namespaceOverride"), "other", "must preserve chart workload names"),
                (("spec", "valuesFrom"), [{"kind": "ConfigMap", "name": "fixture",
                                            "targetPath": "preflight.enabled"}], "must use inline Helm values"),
                (("spec", "upgrade"), {"preserveValues": True}, "must not preserve prior release values"),
                (("spec", "upgrade", "remediation", "strategy"), "uninstall", "must prohibit uninstall remediation"),
                (("spec", "upgrade", "force"), True, "must prohibit uninstall remediation and force"),
                (("spec", "waitStrategy"), None, "must use the legacy wait strategy"),
                (("spec", "waitStrategy", "name"), "poller", "must use the legacy wait strategy"),
                (("spec", "values", "sidecarImages", "provisioner", "digest"), "", "planned workload image pin differs for csi-provisioner"),
                (("spec", "values", "storageClassReconcile"), {"enabled": True}, "must disable the StorageClass reconcile hook"),
                (("spec", "values", "controller", "replicaCount"), 2, "must declare controller.replicaCount"),
                (("spec", "values", "snapshotter"), {}, "must declare snapshotter.enabled: false"),
                (("spec", "values", "snapshotter", "enabled"), "false", "must declare snapshotter.enabled: false"),
                (("spec", "values", "node", "requireTopology"), False, "must declare node.requireTopology"),
                (("spec", "values", "node", "extraEnv"), None, "requires literal ONE_CSI_CEPHFS_STRICT_NODE_BINDING"),
                (("spec", "values", "node", "extraEnv"), [{**STRICT_BINDING_ENV, "value": True}],
                 "requires literal ONE_CSI_CEPHFS_STRICT_NODE_BINDING"),
                (("spec", "values", "node", "extraEnv"), [STRICT_BINDING_ENV, STRICT_BINDING_ENV],
                 "requires literal ONE_CSI_CEPHFS_STRICT_NODE_BINDING"),
                (("spec", "values", "node", "extraEnv"), [
                    {"name": STRICT_BINDING_ENV["name"], "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
                ], "requires literal ONE_CSI_CEPHFS_STRICT_NODE_BINDING"),
                (("spec", "values", "driver", "env"), [STRICT_BINDING_ENV], "must set strict node binding in node.extraEnv"),
                (("spec", "values", "driver", "env"), [
                    {"name": "ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE", "value": "other"},
                ], "requires literal ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE"),
                (("spec", "values", "controller", "extraEnv"), [
                    {"name": "ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE", "value": "other"},
                ], "requires literal ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE"),
                (("spec", "values", "inventoryController", "extraEnv"), [
                    {"name": "ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE", "value": "other"},
                ], "requires literal ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE"),
                (("spec", "values", "node", "extraEnv"), [
                    STRICT_BINDING_ENV, {"name": "ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE", "value": "kube-system"},
                ], "requires literal ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE"),
                (("spec", "values", "driver", "extraArgs"), ["-nodeid", "1"], "chart-generated --nodeid argument"),
                (("spec", "values", "node", "extraArgs"), ["--nodeid=1"], "chart-generated --nodeid argument"),
                (("spec", "values", "node", "extraArgs"), ["$(EXTRA_ARG)"], "chart-generated --nodeid argument"),
                (("spec", "values", "driver", "env"), [{"name": "NODE_ID", "value": "1"}], "one NODE_ID from spec.nodeName"),
                (("spec", "values", "node", "extraEnv"), [
                    STRICT_BINDING_ENV, {"name": "NODE_ID", "value": "1"},
                ], "one NODE_ID from spec.nodeName"),
                (("spec", "values", "driver", "env"), [
                    {"name": "HTTPS_PROXY", "value": "http://proxy.invalid:3128"},
                ], "Kubernetes HTTPS proxy routing is unverified"),
                (("spec", "values", "node", "extraEnv"), [
                    STRICT_BINDING_ENV, {"name": "https_proxy", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
                ], "Kubernetes HTTPS proxy routing is unverified"),
                (("spec", "values", "driver", "env"), [
                    {"name": "KUBERNETES_SERVICE_HOST", "value": "127.0.0.1"},
                ], "overrides in-cluster Kubernetes settings"),
                (("spec", "values", "node", "extraEnv"), [
                    STRICT_BINDING_ENV, {"name": "KUBERNETES_SERVICE_PORT", "value": "443"},
                ], "overrides in-cluster Kubernetes settings"),
                (("spec", "values", "inventoryController"), {}, "must enable inventoryController in kube-system"),
                (("spec", "values", "inventoryController", "namespace"), "other", "must enable inventoryController in kube-system"),
                (("spec", "values", "driver", "lastNodePreference", "webhook", "enabled"),
                 True, "must declare driver.lastNodePreference.webhook.enabled"),
                (("spec", "values", "preflight"), None, "explicitly enable blocking preflight"),
            ):
                with self.subTest(path=path):
                    invalid_plan = copy.deepcopy(bundle["helmRelease"])
                    target = invalid_plan
                    for key in path[:-1]:
                        target = target[key]
                    target[path[-1]] = value
                    planned.write_text(json.dumps(invalid_plan))
                    with patch("sys.argv", argv), patch("supervise_rollout.subprocess.check_output") as read:
                        with self.assertRaisesRegex(ValueError, error):
                            main()
                        read.assert_not_called()
            valid_plan = copy.deepcopy(bundle["helmRelease"])
            valid_plan["spec"].update(releaseName="opennebula-csi", targetNamespace="kube-system", storageNamespace="kube-system")
            default_class = "storageclass.kubernetes.io/is-default-class"
            valid_plan["spec"]["values"]["storageClasses"] = [
                {"name": "fixture-local", "parameters": {"datastoreIDs": 42}, "annotations": {default_class: "true"}},
                {"name": "fixture-rbd"}, {"name": "fixture-shared"}, {"name": "fixture-retain", "reclaimPolicy": "Retain"},
            ]
            class_census = [
                {"metadata": {"name": name, "labels": {"app.kubernetes.io/managed-by": "Helm"},
                              "annotations": {"meta.helm.sh/release-name": "opennebula-csi",
                                              "meta.helm.sh/release-namespace": "kube-system", **annotations}},
                 "provisioner": "csi.opennebula.io", "parameters": params, "reclaimPolicy": reclaim,
                 "volumeBindingMode": "Immediate", "allowVolumeExpansion": False, "mountOptions": [], "allowedTopologies": []}
                for name, params, reclaim, annotations in (
                    ("fixture-local", {"datastoreIDs": "42"}, "Delete", {default_class: "true"}),
                    ("fixture-rbd", {}, "Delete", {}), ("fixture-shared", None, "Delete", {}),
                    ("fixture-retain", {}, "Retain", {}),
                )
            ]
            class_census.append({"metadata": {"name": "unrelated"}, "provisioner": "other.invalid"})
            for name, claim, labels in (
                ("one-ds-validate-job-manual-store-cef08194", "one-ds-validate-pvc-manual-store-cef08194", {}),
                ("one-ds-bench-job-legacy-69f2c525", "one-ds-bench-pvc-legacy-69f2c525",
                 {"app.kubernetes.io/component": "datastore-benchmark",
                  "storage-provider.opennebula.sparkaiur.io/benchmark-run": "legacy"}),
            ):
                for scenario, error in (
                    ("complete", ""), ("suspended", "can still run or retry" if not labels else ""),
                    ("interrupted auto benchmark handoff", "unresolved auto benchmark Run"),
                    ("stale terminal auto benchmark", "unresolved auto benchmark Run"),
                    ("terminal auto benchmark", ""), ("terminating auto benchmark", ""),
                    ("incomplete benchmark census", "incomplete inventory fio opennebuladatastorebenchmarkruns"),
                    ("staged chart has wrong checksum", "differs from the protected release archive"),
                    ("staged chart changes during census", "staged chart source changed during census"),
                    ("changed planned selector", "plan changes the DaemonSet node placement"),
                    ("changed planned affinity", "plan changes the DaemonSet node placement"),
                    ("removed planned tolerations", "plan changes the DaemonSet node placement"),
                    ("changed planned StorageClass membership", "changes Helm-owned StorageClass membership"),
                    ("changed planned StorageClass default", "changes a Helm-owned StorageClass definition"),
                    ("StorageClass provisioner changes during census", "changes a Helm-owned StorageClass definition"),
                    ("RC4 deployed", "Flux chart version differs"),
                    ("unready Node", "peer Node 2 is not Ready"),
                    ("Node becomes unready during census", "peer Node 2 is not Ready"),
                    ("DaemonSet becomes unready during census", "another node unavailable"),
                    ("CSI Pod becomes unready during census", "another node unavailable"),
                    ("Node replaced during census", "RC3 node cohort changed during census"),
                    ("CSI Pod replaced during census", "RC3 node cohort changed during census"),
                    ("DaemonSet replaced during census", "RC3 node cohort changed during census"),
                    ("DaemonSet generation changes during census", "RC3 node cohort changed during census"),
                    ("CSI Pod missing UID", "CSI pod identity is unverified"),
                    ("CSI Pods share UID", "CSI pod identity is unverified"),
                    ("Node and Pod census order changes", ""),
                    ("CSI controller Pod replaced during census", "RC3 CSI controller changed during census"),
                    ("CSI controller has stale counters", "one Ready CSI controller replica"),
                    ("unlabeled extra CSI controller Pod", "exactly one observed CSI controller Pod"),
                    ("receipt expires during final readiness", "quiescence evidence expired"),
                    ("retry", "can still run or retry"),
                    ("running pod", "can still run"), ("proven native disk running", ""),
                    ("foreign owner", "cannot attribute"),
                    ("old inventory controller", "controller Pod can still start"),
                    ("unfrozen inventory deployment", "controller is not stopped"),
                    ("controller restarted after Jobs read", "hold changed during census"),
                    ("inventory Pod appears during reclaim census", "controller Pod can still start"),
                    ("Helm deployment changed during census", "RC3 Helm deployment changed during census"),
                    ("HelmRelease starts terminating", "HelmRelease is terminating"),
                    ("HelmChart starts terminating", "current Flux HelmChart does not verify"),
                    ("HelmRepository starts terminating", "current Flux HelmChart source artifact is unverified"),
                    ("legacy sources remain ready", ""),
                    ("HelmRelease is replaced", "RC3 Helm deployment changed during census"),
                    ("HelmRelease generation changes", "RC3 Helm deployment changed during census"),
                    ("HelmRelease spec changes", "RC3 Helm deployment changed during census"),
                    ("receipt expired during census", "quiescence evidence expired"),
                    ("released PV missing claim", "unresolved CephFS reclaim custody"),
                    ("terminating validation PV", "unresolved CephFS reclaim custody"),
                    ("terminating Retain PV", "unresolved CephFS reclaim custody"),
                    ("released Retain PV", "unresolved CephFS reclaim custody"),
                    ("Retain without reciprocal binding", "unresolved CephFS reclaim custody"),
                    ("validation claim deleting", "unresolved CephFS reclaim custody"),
                    ("bound Delete then claim disappears", "unresolved CephFS reclaim custody"),
                    ("bound unknown policy", "unresolved CephFS reclaim custody"),
                    ("bound Retain", "may resume fio" if not labels else ""),
                    ("ownerless bound Retain", "may resume fio" if not labels else ""),
                    ("ownerless unverified backing", "may resume fio" if not labels else "unresolved CephFS reclaim custody"),
                    ("bound native disk", ""),
                    ("legacy claim without Job", "unresolved CephFS reclaim custody"),
                    ("ordinary similarly named CephFS PV", ""),
                    ("pending Delete class", "can provision unresolved CephFS reclaim"),
                    ("pending Retain class with available Delete PV", "can provision unresolved CephFS reclaim"),
                    ("pending native block", ""),
                ):
                    with self.subTest(name=name, scenario=scenario):
                        plan = copy.deepcopy(valid_plan)
                        values = plan["spec"]["values"]
                        if scenario == "changed planned selector":
                            values["node"]["nodeSelector"] = {"fixture.example/pool": "other"}
                        if scenario == "changed planned affinity":
                            values["node"]["affinity"] = {"nodeAffinity": {
                                "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": []},
                            }}
                        if scenario == "removed planned tolerations":
                            values["node"]["tolerations"] = []
                        if scenario == "changed planned StorageClass membership":
                            values["storageClasses"][1]["name"] = "other"
                        if scenario == "changed planned StorageClass default":
                            values["storageClasses"][0]["annotations"][default_class] = "false"
                        planned.write_text(json.dumps(plan))
                        template = {"containers": [{"name": "fio", "image": "fixture/fio",
                                                    "volumeMounts": [{"name": "data", "mountPath": "/data"}]}],
                                    "restartPolicy": "Never", "volumes": [{"name": "data",
                                        "persistentVolumeClaim": {"claimName": claim}}]}
                        job = {
                            "apiVersion": "batch/v1", "kind": "Job",
                            "metadata": {"name": name, "namespace": "inventory",
                                         "uid": "legacy-job", "labels": labels},
                            "spec": {"template": {"spec": template}},
                            "status": {"conditions": [{"type": "Complete", "status": "True"}]},
                        }
                        pods = [{
                            "metadata": {"name": name + "-x2f9h", "namespace": "inventory", "uid": "legacy-pod",
                                         "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "controller": True,
                                                              "name": name, "uid": "legacy-job"}]},
                            "spec": template, "status": {"phase": "Succeeded"},
                        }]
                        workload = copy.deepcopy(inventory)
                        if scenario == "retry":
                            # A failed attempt alone does not make the Job terminal.
                            job["status"] = {"failed": 1}
                        if scenario == "suspended":
                            job["spec"]["suspend"] = True
                            job["status"]["conditions"][0]["type"] = "Suspended"
                        if scenario in ("running pod", "proven native disk running"):
                            pods[0]["status"]["phase"] = "Running"
                        if scenario == "proven native disk running":
                            job["status"] = {"active": 1}
                        if scenario == "foreign owner":
                            pods[0]["metadata"]["ownerReferences"][0]["uid"] = "foreign-job"
                        if scenario == "unfrozen inventory deployment":
                            workload["spec"]["replicas"] = 1
                        if scenario == "old inventory controller":
                            pods.append({"metadata": {"name": "inventory-old", "namespace": "kube-system"},
                                         "spec": {"containers": [{"name": "inventory-controller"}]},
                                         "status": {"phase": "Running"}})
                        pods.append({"metadata": {"name": "application", "namespace": "inventory"},
                                     "spec": {"containers": [{"name": "application"}],
                                              "volumes": [{"persistentVolumeClaim": {
                                                  "claimName": "one-ds-bench-pvc-unrelated-01234567"}}]},
                                     "status": {"phase": "Running"}})

                        claims, volumes = [], []
                        if scenario in ("released PV missing claim", "terminating validation PV",
                                        "validation claim deleting", "ordinary similarly named CephFS PV",
                                        "bound Delete then claim disappears", "bound unknown policy",
                                        "bound Retain", "ownerless bound Retain", "ownerless unverified backing",
                                        "bound native disk", "legacy claim without Job", "proven native disk running",
                                        "terminating Retain PV", "released Retain PV",
                                        "Retain without reciprocal binding"):
                            ordinary = scenario == "ordinary similarly named CephFS PV"
                            pv_claim = "one-ds-bench-pvc-unrelated-01234567" if ordinary else claim
                            missing = scenario == "released PV missing claim"
                            volumes.append({
                                "metadata": {"name": "pvc-legacy", "uid": "legacy-pv"},
                                "spec": {"persistentVolumeReclaimPolicy": "Delete",
                                         "claimRef": {"namespace": "inventory", "name": pv_claim, "uid": "legacy"},
                                         "csi": {"driver": "csi.opennebula.io", "volumeHandle": "cephfs:fixture"}},
                                "status": {"phase": "Released" if missing or scenario == "released Retain PV" else "Bound"},
                            })
                            if scenario in ("bound Retain", "ownerless bound Retain", "ownerless unverified backing",
                                            "terminating Retain PV", "released Retain PV",
                                            "Retain without reciprocal binding"):
                                volumes[0]["spec"]["persistentVolumeReclaimPolicy"] = "Retain"
                            if scenario == "bound unknown policy":
                                del volumes[0]["spec"]["persistentVolumeReclaimPolicy"]
                            if scenario in ("bound native disk", "proven native disk running"):
                                volumes[0]["spec"]["csi"].update(volumeHandle="pvc-legacy", volumeAttributes={
                                    "storage-provider.opennebula.sparkaiur.io/backend": "ceph-rbd",
                                })
                            if scenario == "ownerless unverified backing":
                                volumes[0]["spec"]["csi"]["volumeHandle"] = "pvc-legacy"
                            if scenario in ("terminating validation PV", "terminating Retain PV"):
                                volumes[0]["metadata"]["deletionTimestamp"] = verified_at.isoformat()
                            if scenario == "Retain without reciprocal binding":
                                volumes[0]["spec"]["claimRef"]["uid"] = "other-claim"
                            if not missing:
                                claims.append({
                                    "metadata": {"namespace": "inventory", "name": pv_claim, "uid": "legacy",
                                                 "labels": {} if ordinary else labels},
                                    "spec": {"volumeName": "pvc-legacy"}, "status": {"phase": "Bound"},
                                })
                            if scenario == "validation claim deleting":
                                claims[0]["metadata"]["deletionTimestamp"] = verified_at.isoformat()

                        if scenario.startswith("pending "):
                            claims.append({
                                "metadata": {"namespace": "inventory", "name": claim, "uid": "legacy",
                                             "labels": labels},
                                "spec": {"storageClassName": "validation-storage",
                                         "volumeMode": "Block" if scenario == "pending native block" else "Filesystem"},
                                "status": {"phase": "Pending"},
                            })

                        if scenario == "pending Retain class with available Delete PV":
                            volumes.append({
                                "metadata": {"name": "available-cephfs", "uid": "available-pv"},
                                "spec": {"storageClassName": "validation-storage",
                                         "persistentVolumeReclaimPolicy": "Delete",
                                         "csi": {"driver": "csi.opennebula.io", "volumeHandle": "cephfs:fixture"}},
                                "status": {"phase": "Available"},
                            })

                        now = verified_at
                        inventory_reads = 0
                        legacy_chart = scenario in (
                            "HelmChart starts terminating", "HelmRepository starts terminating", "legacy sources remain ready",
                        )
                        source_ref = {"kind": "HelmRepository", "name": "fixture-source"}

                        class FixtureClock(dt.datetime):
                            @classmethod
                            def now(cls, tz=None):
                                return now

                        def output(command, **kwargs):
                            nonlocal now, inventory_reads
                            query = command[5:]
                            if query == ["get", "ns", "kube-system", "-o", "json"]:
                                return json.dumps({"metadata": {"uid": receipt["clusterUID"]}})
                            if query == ["version", "-o", "json"]:
                                return json.dumps({"serverVersion": {"gitVersion": "v1.36.6"}})
                            if tuple(query[:-2]) == RC1_CHART_QUERY:
                                chart = copy.deepcopy(bundle["chartSource"]["helmChart"])
                                if scenario == "staged chart has wrong checksum":
                                    chart["status"]["artifact"]["digest"] = "sha256:" + "5" * 64
                                if scenario == "staged chart changes during census" and inventory_reads == 2:
                                    chart["metadata"]["uid"] = "new-chart"
                                return json.dumps(chart)
                            if tuple(query[:-2]) == RC1_REPOSITORY_QUERY:
                                return json.dumps(bundle["chartSource"]["gitRepository"])
                            if query == ["get", "storageclasses.storage.k8s.io", "-o", "json"]:
                                observed = copy.deepcopy(class_census)
                                if scenario == "StorageClass provisioner changes during census" and inventory_reads == 2:
                                    observed[0]["provisioner"] = "other.invalid"
                                return json.dumps({"items": observed})
                            if query == ["-n", "kube-system", "get", "statefulset", "opennebula-csi-controller", "-o", "json"]:
                                observed = copy.deepcopy(bundle["controller"])
                                if scenario == "CSI controller has stale counters":
                                    observed["status"]["currentReplicas"] = 0
                                return json.dumps(observed)
                            if query == ["-n", "kube-system", "get", "pods", "-o", "json"]:
                                pod = copy.deepcopy(bundle["controlPods"]["items"][0])
                                if inventory_reads == 2 and scenario == "CSI controller Pod replaced during census":
                                    pod["metadata"]["uid"] = "replacement-controller"
                                controller_pods = [pod]
                                if scenario == "unlabeled extra CSI controller Pod":
                                    extra = copy.deepcopy(pod)
                                    extra["metadata"].update(name="opennebula-csi-controller-1", uid="extra-controller", labels={})
                                    controller_pods.append(extra)
                                return json.dumps({"items": controller_pods})
                            if query == ["-n", "kube-system", "get", "ds", "opennebula-csi-node", "-o", "json"]:
                                observed = copy.deepcopy(bundle["daemonset"])
                                observed["spec"]["template"]["spec"].update(
                                    nodeSelector={}, affinity={"nodeAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": []}},
                                    tolerations=[{"key": "", "operator": "Exists", "value": "", "effect": ""}],
                                )
                                if inventory_reads == 2:
                                    if scenario == "DaemonSet becomes unready during census":
                                        observed["status"]["numberReady"] = 2
                                    elif scenario == "DaemonSet replaced during census":
                                        observed["metadata"]["uid"] = "replacement-daemonset"
                                    elif scenario == "DaemonSet generation changes during census":
                                        observed["metadata"]["generation"] += 1
                                        observed["status"]["observedGeneration"] = observed["metadata"]["generation"]
                                return json.dumps(observed)
                            if query == ["-n", "kube-system", "get", "pods", "-l",
                                         "app.kubernetes.io/component=node,app.kubernetes.io/instance=opennebula-csi", "-o", "json"]:
                                observed = copy.deepcopy(bundle["nodePods"])
                                if inventory_reads == 2:
                                    items = observed["items"]
                                    if scenario == "CSI Pod becomes unready during census":
                                        items[2]["status"]["containerStatuses"][0]["ready"] = False
                                    elif scenario == "CSI Pod replaced during census":
                                        items[2]["metadata"]["uid"] = "replacement-pod"
                                    elif scenario == "DaemonSet replaced during census":
                                        for pod in items:
                                            pod["metadata"]["ownerReferences"][0]["uid"] = "replacement-daemonset"
                                    elif scenario == "CSI Pod missing UID":
                                        del items[2]["metadata"]["uid"]
                                    elif scenario == "CSI Pods share UID":
                                        items[2]["metadata"]["uid"] = items[1]["metadata"]["uid"]
                                    elif scenario == "Node and Pod census order changes":
                                        items.reverse()
                                return json.dumps(observed)
                            if query == ["get", "--raw", "/api/v1/nodes"]:
                                census = ready_node_census()
                                if scenario == "unready Node" or (
                                    inventory_reads == 2 and scenario == "Node becomes unready during census"
                                ):
                                    census["items"][2]["status"]["conditions"][0]["status"] = "False"
                                if inventory_reads == 2 and scenario == "receipt expires during final readiness":
                                    now = verified_at + dt.timedelta(seconds=301)
                                if inventory_reads == 2 and scenario == "Node replaced during census":
                                    census["items"][2]["metadata"]["uid"] = "replacement-node"
                                if inventory_reads == 2 and scenario == "Node and Pod census order changes":
                                    census["items"].reverse()
                                return json.dumps(census)
                            if query == ["-n", "kube-system", "get", "helmrelease", "opennebula-csi", "-o", "json"]:
                                observed = copy.deepcopy(release)
                                if scenario == "RC4 deployed":
                                    observed["status"]["history"][0]["chartVersion"] = "0.6.0-rc.4"
                                if legacy_chart:
                                    observed["spec"]["chart"]["spec"].update(
                                        chart="opennebula-csi", version=">=0.6.0-rc.1 <0.6.0", sourceRef=source_ref)
                                    observed["status"]["helmChart"] = "kube-system/kube-system-opennebula-csi"
                                if inventory_reads == 2:
                                    if scenario == "Helm deployment changed during census":
                                        observed["status"]["lastAttemptedConfigDigest"] = "sha256:" + "b" * 64
                                        observed["status"]["history"][0].update(version=5, configDigest="sha256:" + "b" * 64)
                                    elif scenario == "HelmRelease starts terminating":
                                        observed["metadata"]["deletionTimestamp"] = verified_at.isoformat()
                                    elif scenario == "HelmRelease is replaced":
                                        observed["metadata"]["uid"] = "replacement-release"
                                    elif scenario == "HelmRelease generation changes":
                                        observed["metadata"]["generation"] += 1
                                        generation = observed["metadata"]["generation"]
                                        observed["status"]["observedGeneration"] = generation
                                        observed["status"]["conditions"][0]["observedGeneration"] = generation
                                    elif scenario == "HelmRelease spec changes":
                                        observed["spec"]["interval"] = "10m"
                                return json.dumps(observed)
                            if query == ["-n", "kube-system", "get", "helmcharts.source.toolkit.fluxcd.io",
                                         "kube-system-opennebula-csi", "-o", "json"]:
                                metadata = {"namespace": "kube-system", "name": "kube-system-opennebula-csi", "generation": 1}
                                if inventory_reads == 2 and scenario == "HelmChart starts terminating":
                                    metadata["deletionTimestamp"] = verified_at.isoformat()
                                return json.dumps({
                                    "kind": "HelmChart", "metadata": metadata,
                                    "spec": {"chart": "opennebula-csi", "version": ">=0.6.0-rc.1 <0.6.0", "sourceRef": source_ref},
                                    "status": {"observedGeneration": 1, "conditions": [{"type": "Ready", "status": "True"}],
                                               "artifact": {"revision": "0.6.0-rc.3"}, "observedSourceArtifactRevision": "sha256:fixture"},
                                })
                            if query == ["-n", "kube-system", "get", "helmrepositories.source.toolkit.fluxcd.io",
                                         "fixture-source", "-o", "json"]:
                                metadata = {"namespace": "kube-system", "name": "fixture-source", "generation": 1}
                                if inventory_reads == 2 and scenario == "HelmRepository starts terminating":
                                    metadata["deletionTimestamp"] = verified_at.isoformat()
                                return json.dumps({
                                    "kind": "HelmRepository", "metadata": metadata,
                                    "status": {"observedGeneration": 1, "conditions": [{"type": "Ready", "status": "True"}],
                                               "artifact": {"revision": "sha256:fixture"}},
                                })
                            if query == BENCHMARK_RUN_LIST_QUERY:
                                self.assertEqual(inventory_reads, 1)
                                runs = []
                                if scenario == "interrupted auto benchmark handoff":
                                    runs = [{"metadata": {"name": "auto", "generation": 1}, "spec": {"datastoreID": 42}},
                                            {"metadata": {"name": "ds-42-legacy-child", "generation": 1},
                                             "spec": {"datastoreID": 42}}]
                                elif scenario in ("stale terminal auto benchmark", "terminal auto benchmark"):
                                    runs = [{"metadata": {"name": "auto", "generation": 2},
                                             "status": {"phase": "Failed",
                                                        "observedGeneration": 1 if scenario.startswith("stale") else 2}}]
                                elif scenario == "terminating auto benchmark":
                                    runs = [{"metadata": {"name": "auto", "deletionTimestamp": verified_at.isoformat()}}]
                                metadata = {"continue": "fixture-next-page"} if scenario == "incomplete benchmark census" else {}
                                return json.dumps({"items": runs, "metadata": metadata})
                            if query == ["get", "jobs", "-A", "-o", "json"]:
                                self.assertEqual(inventory_reads, 1)
                                self.assertNotIn(scenario, ("old inventory controller", "unfrozen inventory deployment"))
                                return json.dumps({"items": [] if scenario in (
                                    "released PV missing claim", "legacy claim without Job",
                                    "ownerless bound Retain", "ownerless unverified backing", "interrupted auto benchmark handoff",
                                ) or scenario.startswith("pending ") else [job]})
                            if query == ["get", "pods", "-A", "-o", "json"]:
                                return json.dumps({"items": pods[1:] if scenario in (
                                    "released PV missing claim", "legacy claim without Job",
                                    "ownerless bound Retain", "ownerless unverified backing", "interrupted auto benchmark handoff",
                                ) or scenario.startswith("pending ") else pods})
                            if query == ["get", "pv", "-A", "-o", "json"]:
                                return json.dumps({"items": volumes})
                            if query == ["get", "pvc", "-A", "-o", "json"]:
                                if scenario == "receipt expired during census":
                                    now = verified_at + dt.timedelta(seconds=301)
                                if scenario == "inventory Pod appears during reclaim census":
                                    pods.append({"metadata": {"name": "inventory-late", "namespace": "kube-system"},
                                                 "spec": {"containers": [{"name": "inventory-controller"}]},
                                                 "status": {"phase": "Pending"}})
                                snapshot = json.dumps({"items": claims})
                                if scenario == "bound Delete then claim disappears":
                                    claims.clear()
                                return snapshot
                            if query == ["get", "storageclass", "validation-storage", "-o", "json"]:
                                return json.dumps({"metadata": {"name": "validation-storage"},
                                                   "provisioner": "csi.opennebula.io",
                                                   "reclaimPolicy": "Retain" if scenario == "pending Retain class with available Delete PV" else "Delete",
                                                   "parameters": {"driver": "cephfs"}})
                            self.assertEqual(query, ["-n", "kube-system", "get", "deployment",
                                                     "opennebula-csi-inventory", "-o", "json"])
                            inventory_reads += 1
                            if scenario == "controller restarted after Jobs read" and inventory_reads == 2:
                                workload["metadata"].update(generation=6, resourceVersion="802")
                                workload["status"]["observedGeneration"] = 6
                            return json.dumps(workload)

                        with (patch("sys.argv", argv), patch("supervise_rollout.subprocess.check_output", side_effect=output),
                              patch("supervise_rollout.dt", SimpleNamespace(datetime=FixtureClock, timezone=dt.timezone)),
                              patch("supervise_rollout.subprocess.run") as mutate, redirect_stdout(io.StringIO()) as out):
                            if error:
                                with self.assertRaisesRegex(ValueError, error):
                                    main()
                                self.assertEqual(out.getvalue(), "")
                            else:
                                main()
                                self.assertEqual(json.loads(out.getvalue()), {"rc3InventoryFioQuiescent": True, "executed": False})
                            mutate.assert_not_called()

    def test_hpldb_replaces_only_the_approved_pod_at_the_current_revision(self):
        import io
        from contextlib import redirect_stderr, redirect_stdout
        from types import SimpleNamespace
        from supervise_rollout import main

        run_fixture = subprocess.run
        raw_delete = """
import json, sys
assert sys.argv[1:] == ["delete", "--raw", "/api/v1/namespaces/kube-system/pods/plugin-0", "-f", "-"]
options = json.load(sys.stdin)
assert options == {"apiVersion": "v1", "kind": "DeleteOptions", "gracePeriodSeconds": 30,
                   "preconditions": {"uid": "approved-0", "resourceVersion": "10"}}
print(json.dumps({"apiVersion": "v1", "kind": "Pod",
                  "metadata": {"name": "plugin-0", "namespace": "kube-system", "uid": "approved-0",
                               "deletionTimestamp": "2026-11-25T20:00:00Z"},
                  "status": {"phase": "Running"}}))
"""

        candidate, bundle = rc1_evidence(self.candidate, self.bundle)
        ds = bundle["daemonset"]
        ds["metadata"]["resourceVersion"] = "1"
        current = bundle["revisions"]["items"][0]
        replacement = bundle["nodePods"]["items"]
        replacement[0]["metadata"].update(uid="replacement-0", resourceVersion="21")
        old = copy.deepcopy(replacement)
        old[0]["metadata"].update(uid="approved-0", resourceVersion="10")
        old[0]["metadata"]["labels"]["controller-revision-hash"] = "old"
        del old[0]["spec"]["containers"][0]["env"]
        node = {
            "metadata": {"uid": "node-0", "name": "0"},
            "spec": {"unschedulable": True},
            "status": {"conditions": [{"type": "Ready", "status": "True"}]},
        }
        proof = {
            "remainingFuseMounts": [], "remainingFuseProcesses": [],
            "command": "fixture inspection", "outputSHA256": "c" * 64, "namespaceIDs": ["mnt:1"],
        }
        receipt = {
            "kind": "OpenNebulaFuseDrain/v1",
            "cluster": "hpldb",
            "clusterUID": "fixture-lab-uid",
            "node": "0",
            "nodeUID": "node-0",
            "nodePodUID": "approved-0",
            "candidateSHA256": bundle["candidateSHA256"],
            "verifiedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
            "operatorApproval": "replace hpldb/0/approved-0",
            "rolloutInputsFrozen": True,
            "rc3InventoryFio": {
                "startsPrevented": True, "retryHoldsFrozen": True,
                "mountsAndProcessesClear": True, "reclaimInputsFrozen": True, "evidenceSHA256": "b" * 64,
            },
            "inspections": dict.fromkeys(("hostMountNamespace", "pluginMountNamespace", "consumerMountNamespaces"), proof),
            "kernelMountsPreserved": True, "vmAttachmentsPreserved": True,
            "consumerPods": [{
                "namespace": "fixture-consumers", "uid": "original-consumer",
                "selectorKey": "app", "selectorValue": "consumer",
                "controller": {"kind": "Deployment", "name": "consumer", "uid": "consumer-control"},
            }],
        }
        with tempfile.TemporaryDirectory() as tmp:
            c, r = Path(tmp) / "candidate.json", Path(tmp) / "drain.json"
            c.write_text(json.dumps(candidate))
            argv = ["supervise_rollout.py", "--context", "hpldb", "--node", "0", "--candidate", str(c), "--drain", str(r)]
            post_delete_errors = {
                "replacement proxy from ConfigMap": "Kubernetes HTTPS proxy routing is unverified",
                "replacement credential mount missing": "credential mount is unverified",
                "replacement strict env missing": "requires literal ONE_CSI_CEPHFS_STRICT_NODE_BINDING",
                "replacement binding read denied": "denied get persistentvolumeclaims",
                "replacement node access denied": "denied get nodes/0",
                "replacement proof expires during final census": "mount/process evidence expired",
                "slow replacement": "RC3 inventory fio quiescence evidence expired",
                "manual Retain PV appears after delete": "may resume fio",
                "replacement daemonset changes during final hold": "does not match current daemonset template",
                "replacement unready during final hold read": "node pod changed during replacement",
                "hold released during replacement authority read": "FUSE consumer controller is not quiesced",
                "hold released during replacement": "FUSE consumer controller is not quiesced",
                "node recreated": "node UID differs",
                "node missing": "cannot verify approved node",
                "node uncordoned": "node must be cordoned",
                "node terminating": "node is terminating",
                "template changed": "does not match current daemonset template",
                "strategy changed": "wrong live update strategy",
                "revision owner changed": "candidate revision not owned",
                "daemonset replaced": "daemonset changed during replacement",
                "replacement counters lag until evidence expires": "RC3 inventory fio quiescence evidence expired",
                "replacement became unready": "another node unavailable",
                "replacement started terminating": "another node unavailable",
                "replacement UID changed": "node pod changed during final read",
                "replacement owner changed": "unowned node pod",
                "replacement revision changed": "replacement revision differs",
                "replacement runtime digest changed": "not ready at candidate digest",
                "revision drift during replacement pod read": "candidate revision not owned",
                "node drift during replacement pod read": "node must be cordoned",
                "replacement became unready during authority read": "node pod changed during replacement",
                "replacement started terminating during authority read": "node pod changed during replacement",
                "replacement revision drifts during hold read": "candidate revision not owned",
                "replacement chart drifts during hold read": "Flux chart version differs",
                "replacement chart archive changes": "differs from the protected release archive",
                "replacement release config redeployed": "rollout inputs changed during replacement",
                "replacement inventory pin drifts during hold read": "inventory workload image pin differs for inventory-controller",
                "replacement inventory digest drifts": "not ready at candidate digest",
                "replacement control readiness lost during final authority read": "pod Ready condition is not True",
                "replacement extra CSI controller Pod": "exactly one observed CSI controller Pod",
                "replacement final peer unready": "another node unavailable",
                "replacement final peer terminating": "another node unavailable",
                "replacement final peer missing": "eligible pod coverage differs",
                "replacement final peer unowned": "unowned node pod",
                "replacement final peer UID ambiguous": "peer pod identity is unverified",
                "replacement final peer replaced": "peer pods changed during replacement",
                "replacement peer Node NotReady": "peer Node 2 is not Ready",
                "replacement peer Node recreated": "peer Node identities changed",
                "replacement peer readiness rotates": "peer Node 2 is not Ready",
                "auto benchmark appears after deletion": "unresolved auto benchmark Run",
            }
            post_delete_interruptions = {
                "replacement list fails": subprocess.CalledProcessError,
                "replacement polling interrupted": KeyboardInterrupt,
            }
            live_evidence_errors = {
                "live chart deployed RC4": "Flux chart version differs",
                "live chart references a different source": "must reference the staged RC1 HelmChart",
                "live chart archive differs": "differs from the protected release archive",
                "live chart attempted RC4": "attempted chart revision differs",
                "live chart generation unobserved": "current Flux HelmRelease generation",
                "same-version preflight failed": "current Flux HelmRelease attempt failed",
                "same-version attempt stalled": "current Flux HelmRelease attempt failed",
                "wrong HelmRelease": "unexpected hpldb HelmRelease identity",
                "wrong server minor": "unexpected Kubernetes minor",
                "controller pin drift": "controller workload image pin differs for csi-provisioner",
                "inventory pin drift": "inventory workload image pin differs for inventory-controller",
                "unexpected pinned controller snapshotter": "controller workload must omit csi-snapshotter",
                "live release enables snapshotter": "must declare snapshotter.enabled: false",
                "missing required controller sidecar": "required controller containers missing",
            }
            before_delete_errors = {
                "node account automount disabled": "token automount is disabled",
                "template HTTPS proxy configured": "Kubernetes HTTPS proxy routing is unverified",
                "template in-cluster settings overridden": "overrides in-cluster Kubernetes settings",
                "template strict env missing": "requires literal ONE_CSI_CEPHFS_STRICT_NODE_BINDING",
                "predelete binding read denied": "denied get persistentvolumeclaims",
                "predelete node access denied": "denied get nodes/0",
                "node DaemonSet terminates before delete": "node DaemonSet is terminating",
                "node ControllerRevision terminates before delete": "node ControllerRevision is terminating",
                "drain expires during final census": "mount/process evidence expired",
                "bound legacy Delete PV after chart": "unresolved CephFS reclaim custody",
                "manual Retain PV after chart": "may resume fio",
                "auto benchmark remains after chart": "unresolved auto benchmark Run",
                "missing inventory fio proof": "RC3 inventory fio quiescence evidence missing",
                "missing rollout freeze": "operator rollout input freeze confirmation missing",
                "extra CSI controller Pod before deletion": "exactly one observed CSI controller Pod",
                "approved Flux values change during final hold": "rollout inputs changed during drain validation",
                "approved release config redeployed": "rollout inputs changed during drain validation",
                "release config redeployed during first CSI Pod census": "rollout inputs changed during drain validation",
                "release config redeployed during inventory census": "rollout inputs changed during drain validation",
                "approved Helm revision changed": "rollout inputs changed during drain validation",
                "peer unready during final hold read": "another node unavailable",
                "peer unready during inventory census": "another node unavailable",
                "peer readiness lost during final authority read": "another node unavailable",
                "target changed during final census": "node pod changed during drain validation",
                "approved control readiness lost during final authority read": "pod Ready condition is not True",
                "old controller pod": "old control pod revision",
                "foreign controller revision": "current controller revision is unowned",
                "old inventory ReplicaSet": "unowned control pod or old inventory ReplicaSet",
                "pending inventory pod": "pod not Running",
                "wrong controller runtime digest": "not ready at candidate digest",
                "hold released during approved authority read": "FUSE consumer controller is not quiesced",
                "approved chart drifts during hold read": "must reference the staged RC1 HelmChart",
                "approved controller pin drifts during hold read": "controller workload image pin differs for csi-provisioner",
                "peer goes unready during hold read": "another node unavailable",
                "hold released after namespace census": "FUSE consumer controller is not quiesced",
                "consumer returns after namespace census": "FUSE consumer controller is not quiesced",
                "hold changed after namespace census": "FUSE consumer controller hold changed",
                "approved pod became unready": "approved pod is no longer Ready",
                "approved pod started terminating": "approved pod is no longer Ready",
                "approved pod UID changed": "node pod changed during final read",
                "revision drift during approved pod read": "candidate revision not owned",
                "node drift during approved pod read": "node must be cordoned",
                "template drift during control read": "does not match current daemonset template",
                "approved became unready during authority read": "node pod changed during drain validation",
                "approved started terminating during authority read": "node pod changed during drain validation",
                "final daemonset ready count fell": "another node unavailable",
                "final daemonset available count fell": "another node unavailable",
                "final peer pod unready": "another node unavailable",
                "final peer pod missing": "eligible pod coverage differs",
                "final peer pod unowned": "unowned node pod",
                "peer replaced between censuses": "peer pods changed during drain validation",
                "initial peer Node NotReady": "peer Node 1 is not Ready",
                "initial peer Node missing": "cannot verify peer Node 1",
                "initial peer Node misnamed": "cannot verify peer Node 1",
                "initial peer Node UID missing": "peer Node 1 identity is unverified",
                "initial peer Node UID duplicated": "peer Node 2 identity is unverified",
                "initial peer Node terminating": "peer Node 1 is terminating",
                "initial Node census is partial": "incomplete Node census",
                "initial Node census repeats peer": "duplicate Node 2",
                "final peer Node NotReady": "peer Node 2 is not Ready",
                "final peer Node recreated": "peer Node identities changed",
                "final peer readiness rotates": "peer Node 2 is not Ready",
                "original consumer returns": "consumer still running",
                "replacement consumer returns": "consumer replacement on node",
                "peer goes unready during consumer read": "another node unavailable",
            }
            bad_candidates = {
                "mixed driver pins": "must share the exact CSI driver image",
                "null quarantine baseline": "recorded quarantine inventories are required",
                "missing chart version": "requires the exact RC1 candidate",
                "stable chart version": "requires the exact RC1 candidate",
                "RC4 chart": "requires the exact RC1 candidate",
                "different provider patch": "requires the exact RC1 candidate",
                "invalid source commit": "invalid candidate sourceCommit",
                "missing source tree": "invalid candidate sourceTree",
                "missing resizer pin": "invalid candidate image pin for csi-resizer",
                "unpinned registrar": "invalid candidate image pin for csi-node-driver-registrar",
            }
            for scenario in (
                "dry run", "execute", "replacement readiness counters lag",
                "no named consumers", "peer metadata changes between censuses", "foreign revision", "wrong approval",
                "malformed mount namespace", *before_delete_errors, *live_evidence_errors, *post_delete_errors,
                *post_delete_interruptions, *bad_candidates,
            ):
                with self.subTest(scenario=scenario):
                    approved = copy.deepcopy(receipt)
                    if scenario == "no named consumers":
                        approved["consumerPods"] = []
                    frozen = copy.deepcopy(candidate)
                    if scenario in ("unexpected pinned controller snapshotter", "live release enables snapshotter"):
                        frozen["images"]["csi-snapshotter"] = "registry/snapshotter@sha256:" + "7" * 64
                    if scenario == "mixed driver pins":
                        frozen["images"]["inventory-controller"] = "registry/driver@sha256:" + "1" * 64
                    if scenario == "null quarantine baseline":
                        frozen["quarantineExceptions"]["hpldb"] = None
                    if scenario == "missing chart version":
                        del frozen["chartVersion"]
                    if scenario == "stable chart version":
                        frozen["chartVersion"] = "0.6.0"
                    if scenario == "RC4 chart":
                        frozen["chartVersion"] = "0.6.0-rc.4"
                    if scenario == "different provider patch":
                        frozen["chartVersion"] = "0.6.0-rc.1.one.7.4.3"
                    if scenario == "invalid source commit":
                        frozen["sourceCommit"] = "main"
                    if scenario == "missing source tree":
                        del frozen["sourceTree"]
                    if scenario == "missing resizer pin":
                        del frozen["images"]["csi-resizer"]
                    if scenario == "unpinned registrar":
                        frozen["images"]["csi-node-driver-registrar"] = "registry/registrar:mutable"
                    approved["candidateSHA256"] = hashlib.sha256(
                        json.dumps(frozen, sort_keys=True, separators=(",", ":")).encode()
                    ).hexdigest()
                    c.write_text(json.dumps(frozen))
                    if scenario == "wrong approval":
                        approved["operatorApproval"] = "replace hpldb/0/another-pod"
                    if scenario == "missing inventory fio proof":
                        del approved["rc3InventoryFio"]
                    if scenario == "missing rollout freeze":
                        del approved["rolloutInputsFrozen"]
                    if scenario == "malformed mount namespace":
                        approved["inspections"]["hostMountNamespace"]["namespaceIDs"] = [4026531840]
                    r.write_text(json.dumps(approved))

                    started = dt.datetime.fromisoformat(approved["verifiedAt"])
                    now = started + dt.timedelta(seconds=5)

                    class FixtureClock(dt.datetime):
                        @classmethod
                        def now(cls, tz=None):
                            return now

                    node_reads = 0
                    template_drift = revision_drift = node_drift = False
                    last_pod_read = None
                    last_pod_observation = None
                    pod_drift = False
                    consumer_reads = 0
                    peer_drift = False
                    rollout_drift = False
                    hold_released = False
                    final_hold_phase = None
                    authority_reads = {"initial": 0, "approved": 0, "replacement": 0}
                    redeployed = False
                    control_unready = False
                    pending_final_node_census = False
                    rotating_ready_peer = "1"

                    def node_observation(name, phase):
                        if name == "0":
                            observed = copy.deepcopy(node)
                            observed["metadata"]["labels"] = {"topology.opennebula.sparkaiur.io/system-ds": "200"}
                            if node_drift or (mutate.called and scenario == "node uncordoned"):
                                observed["spec"]["unschedulable"] = False
                            if mutate.called:
                                if scenario == "node recreated":
                                    observed["metadata"]["uid"] = "new-node-uid"
                                elif scenario == "node missing":
                                    return None
                                elif scenario == "node terminating":
                                    observed["metadata"]["deletionTimestamp"] = bundle["capturedAt"]
                            return observed
                        peer = {
                            "metadata": {"name": name, "uid": f"node-{name}", "resourceVersion": "20",
                                         "labels": {"topology.opennebula.sparkaiur.io/system-ds": "200"}},
                            "status": {"conditions": [{"type": "Ready", "status": "True"}]},
                        }
                        metadata = peer["metadata"]
                        if phase and scenario == f"{phase} peer readiness rotates" and name != rotating_ready_peer:
                            peer["status"]["conditions"][0]["status"] = "False"
                        if name == "2" and scenario == f"{phase} peer Node NotReady":
                            peer["status"]["conditions"][0]["status"] = "False"
                        if name == "1":
                            if scenario == "initial peer Node NotReady":
                                peer["status"]["conditions"][0]["status"] = "False"
                            elif scenario == "initial peer Node missing":
                                return None
                            elif scenario == "initial peer Node misnamed":
                                metadata["name"] = "unexpected-peer"
                            elif scenario == "initial peer Node UID missing":
                                del metadata["uid"]
                            elif scenario == "initial peer Node terminating":
                                metadata["deletionTimestamp"] = bundle["capturedAt"]
                            elif scenario == f"{phase} peer Node recreated":
                                metadata.update(uid="recreated-peer-node", resourceVersion="35")
                        if name == "2" and scenario == "initial peer Node UID duplicated":
                            metadata["uid"] = "node-1"
                        if phase and scenario == "peer metadata changes between censuses":
                            metadata.update(resourceVersion="35", annotations={"fixture.example/observed": "true"})
                        return peer

                    def output(command, **kwargs):
                        nonlocal now
                        nonlocal node_reads, template_drift, revision_drift, node_drift, last_pod_read, pod_drift, consumer_reads, peer_drift
                        nonlocal rollout_drift, hold_released, final_hold_phase, control_unready, last_pod_observation, redeployed
                        nonlocal pending_final_node_census, rotating_ready_peer
                        self.assertEqual(command[:4], ["rtk", "proxy", "kc", "hpldb"])
                        if mutate.called:
                            records = stderr.getvalue().splitlines()
                            self.assertEqual(len(records), 1)
                            self.assertEqual(json.loads(records[0])["nodePodUID"], "approved-0")
                            if scenario in post_delete_interruptions:
                                self.assertIn("pods", command)
                                if scenario == "replacement list fails":
                                    raise subprocess.CalledProcessError(1, command)
                                raise KeyboardInterrupt()
                        if tuple(command[5:-2]) == RC1_CHART_QUERY:
                            chart = copy.deepcopy(bundle["chartSource"]["helmChart"])
                            if scenario == "live chart archive differs" or (
                                scenario == "replacement chart archive changes" and mutate.called
                            ):
                                chart["status"]["artifact"]["digest"] = "sha256:" + "5" * 64
                            return json.dumps(chart)
                        if tuple(command[5:-2]) == RC1_REPOSITORY_QUERY:
                            return json.dumps(bundle["chartSource"]["gitRepository"])
                        if tuple(command[5:-2]) == NODE_ACCOUNT_QUERY:
                            account = copy.deepcopy(NODE_ACCOUNT_RESPONSE)
                            if scenario == "node account automount disabled":
                                account["automountServiceAccountToken"] = False
                            return json.dumps(account)
                        if command[5:7] == ["auth", "can-i"]:
                            query = tuple(command[5:])
                            self.assertIn(query, NODE_AUTH_QUERIES | {node_get_query("0")})
                            pending_final_node_census = True
                            denied_node_at = "replacement node access denied" if mutate.called else "predelete node access denied"
                            if scenario == denied_node_at and query == node_get_query("0"):
                                return "no\n"
                            denied_at = "replacement binding read denied" if mutate.called else "predelete binding read denied"
                            return "no\n" if scenario == denied_at and "--all-namespaces" in command else "yes\n"
                        combined = command[5:] == ["-n", "kube-system", "get", "pods", "-o", "json"]
                        if combined and scenario in ("dry run", "execute"):
                            self.assertFalse(pending_final_node_census)
                        if combined and scenario in ("drain expires during final census", "replacement proof expires during final census"):
                            if mutate.called == scenario.startswith("replacement"):
                                now = started + dt.timedelta(seconds=301)
                        if mutate.called and (scenario == "slow replacement" or (
                            scenario == "replacement counters lag until evidence expires" and sleeper.called
                        )):
                            now = started + dt.timedelta(seconds=360)
                        control_items = []
                        manual = scenario == "manual Retain PV after chart" or (
                            scenario == "manual Retain PV appears after delete" and mutate.called
                        )
                        has_legacy_pv = manual or scenario == "bound legacy Delete PV after chart"
                        claim_name = "one-ds-validate-pvc-manual-store-cef08194" if manual else "one-ds-bench-pvc-legacy-69f2c525"
                        if command[5:] == BENCHMARK_RUN_LIST_QUERY:
                            pending = scenario == "auto benchmark remains after chart" or (
                                scenario == "auto benchmark appears after deletion" and mutate.called
                            )
                            return json.dumps({"items": [{"metadata": {"name": "auto", "generation": 1}}] if pending else []})
                        if command[5:] in (["get", "jobs", "-A", "-o", "json"], ["get", "pods", "-A", "-o", "json"]):
                            return json.dumps({"items": []})
                        if command[5:] == ["get", "pv", "-A", "-o", "json"]:
                            volumes = [{
                                "metadata": {"name": "pvc-legacy", "uid": "legacy-pv"},
                                "spec": {"persistentVolumeReclaimPolicy": "Retain" if manual else "Delete",
                                         "claimRef": {"namespace": "inventory", "name": claim_name,
                                                      "uid": "legacy-claim"},
                                         "csi": {"driver": "csi.opennebula.io", "volumeHandle": "cephfs:fixture"}},
                                "status": {"phase": "Bound"},
                            }] if has_legacy_pv else []
                            return json.dumps({"items": volumes})
                        if command[5:] == ["get", "pvc", "-A", "-o", "json"]:
                            if scenario == "peer unready during inventory census":
                                peer_drift = True
                            if scenario == "release config redeployed during inventory census":
                                redeployed = True
                            claims = [{
                                "metadata": {"namespace": "inventory", "name": claim_name,
                                             "uid": "legacy-claim", "labels": {} if manual else {
                                                 "app.kubernetes.io/component": "datastore-benchmark",
                                                 "storage-provider.opennebula.sparkaiur.io/benchmark-run": "legacy",
                                             }},
                                "spec": {"volumeName": "pvc-legacy"}, "status": {"phase": "Bound"},
                            }] if has_legacy_pv else []
                            return json.dumps({"items": claims})
                        if "fixture-consumers" in command:
                            if "deployment" in command:
                                if final_hold_phase == "approved" and scenario == "peer unready during final hold read":
                                    peer_drift = True
                                if final_hold_phase == "replacement" and scenario == "replacement unready during final hold read":
                                    pod_drift = True
                                if final_hold_phase == "approved" and scenario == "approved Flux values change during final hold":
                                    rollout_drift = True
                                if final_hold_phase == "replacement" and scenario == "replacement daemonset changes during final hold":
                                    template_drift = True
                                if last_pod_read and scenario.startswith(last_pod_read + " ") and scenario.endswith("drifts during hold read"):
                                    rollout_drift = True
                                if last_pod_read == "approved" and scenario == "peer goes unready during hold read":
                                    peer_drift = True
                                if last_pod_read == "replacement" and scenario == "replacement revision drifts during hold read":
                                    revision_drift = True
                                released = hold_released or (consumer_reads >= 2 and scenario == "hold released after namespace census") or (
                                    mutate.called and scenario == "hold released during replacement"
                                )
                                returned = consumer_reads >= 2 and scenario == "consumer returns after namespace census"
                                version = "9" if consumer_reads >= 2 and scenario == "hold changed after namespace census" else "8"
                                return json.dumps({
                                    "apiVersion": "apps/v1", "kind": "Deployment",
                                    "metadata": {"namespace": "fixture-consumers", "name": "consumer",
                                                 "uid": "consumer-control", "resourceVersion": version, "generation": 4},
                                    "spec": {"replicas": 1 if released else 0,
                                             "selector": {"matchLabels": {"app": "consumer"}},
                                             "template": {"metadata": {"labels": {"app": "consumer"}}}},
                                    "status": {"observedGeneration": 4, "replicas": 1 if returned else 0},
                                })
                            consumer_reads += 1
                            if consumer_reads == 2 and scenario in ("original consumer returns", "replacement consumer returns"):
                                self.assertEqual(last_pod_read, "approved")
                                uid = "original-consumer" if scenario.startswith("original") else "new-consumer"
                                return json.dumps({"items": [{
                                    "metadata": {"uid": uid, "labels": {"app": "consumer"}},
                                    "spec": {"nodeName": "0"},
                                }]})
                            return json.dumps({"items": []})
                        if command[5:] == ["-n", "kube-system", "get", "controllerrevisions", "-o", "json"]:
                            observed = copy.deepcopy(bundle["revisions"])
                            if scenario == "unexpected pinned controller snapshotter":
                                observed["items"][1]["data"]["spec"]["template"]["spec"]["containers"].append(
                                    {"name": "csi-snapshotter", "image": frozen["images"]["csi-snapshotter"]}
                                )
                            if scenario == "foreign controller revision":
                                observed["items"][1]["metadata"]["ownerReferences"][0]["uid"] = "foreign"
                            return json.dumps(observed)
                        if "replicasets" in command:
                            observed = copy.deepcopy(bundle["replicaSets"])
                            if scenario == "old inventory ReplicaSet":
                                earlier = copy.deepcopy(observed["items"][0])
                                earlier["metadata"].update(uid="inventory-old", name="opennebula-csi-inventory-old")
                                earlier["metadata"]["annotations"]["deployment.kubernetes.io/revision"] = "3"
                                observed["items"].append(earlier)
                            return json.dumps(observed)
                        if combined or "app.kubernetes.io/instance=opennebula-csi,app.kubernetes.io/component in (controller,inventory-controller)" in command:
                            observed = copy.deepcopy(bundle["controlPods"])
                            controller, inventory = observed["items"]
                            if scenario == "unexpected pinned controller snapshotter":
                                image = frozen["images"]["csi-snapshotter"]
                                controller["spec"]["containers"].append({"name": "csi-snapshotter", "image": image})
                                controller["status"]["containerStatuses"].append({"name": "csi-snapshotter", "ready": True, "imageID": image})
                            if scenario == "old controller pod":
                                controller["metadata"]["labels"]["controller-revision-hash"] = "prior"
                            if scenario == "old inventory ReplicaSet":
                                inventory["metadata"]["ownerReferences"][0].update(uid="inventory-old", name="opennebula-csi-inventory-old")
                            if scenario == "pending inventory pod":
                                inventory["status"]["phase"] = "Pending"
                            if scenario == "wrong controller runtime digest":
                                controller["status"]["containerStatuses"][0]["imageID"] = "registry/old@sha256:" + "8" * 64
                            if mutate.called and scenario == "replacement inventory digest drifts":
                                inventory["status"]["containerStatuses"][0]["imageID"] = "registry/old@sha256:" + "8" * 64
                            if control_unready:
                                unready = inventory if mutate.called else controller
                                unready["status"]["conditions"][0]["status"] = "False"
                            if (scenario == "replacement extra CSI controller Pod" and mutate.called
                                    or scenario == "extra CSI controller Pod before deletion"):
                                extra = copy.deepcopy(controller)
                                extra["metadata"].update(name="opennebula-csi-controller-1", uid="controller-extra", labels={})
                                observed["items"].append(extra)
                            if not combined:
                                return json.dumps(observed)
                            control_items = observed["items"]
                        if "ns" in command:
                            return json.dumps({"metadata": {"uid": "fixture-lab-uid"}})
                        if command[5:] == ["version", "-o", "json"]:
                            self.assertFalse(mutate.called)
                            version = "v1.35.6" if scenario == "wrong server minor" else "v1.36.6"
                            return json.dumps({"serverVersion": {"gitVersion": version}})
                        if "statefulset" in command or "deployment" in command:
                            controller = "statefulset" in command
                            key = "controller" if controller else "inventory"
                            kind = "statefulset" if controller else "deployment"
                            self.assertEqual(
                                command[5:],
                                ["-n", "kube-system", "get", kind, f"opennebula-csi-{key}", "-o", "json"],
                            )
                            if scenario == "template drift during control read":
                                template_drift = True
                            workload = copy.deepcopy(bundle[key])
                            containers = workload["spec"]["template"]["spec"]["containers"]
                            if scenario == f"{key} pin drift" or (rollout_drift and f" {key} pin drifts " in scenario):
                                name = "csi-provisioner" if controller else "inventory-controller"
                                next(container for container in containers if container["name"] == name)["image"] = "registry/other@sha256:" + "8" * 64
                            if controller and scenario == "unexpected pinned controller snapshotter":
                                containers.append({"name": "csi-snapshotter", "image": frozen["images"]["csi-snapshotter"]})
                            if controller and scenario == "missing required controller sidecar":
                                containers[:] = [container for container in containers if container["name"] != "csi-resizer"]
                            return json.dumps(workload)
                        if "helmrelease" in command:
                            phase = "replacement" if mutate.called else last_pod_read or "initial"
                            if last_pod_read == phase and scenario.startswith(phase) and scenario.endswith("during authority read"):
                                pod_drift = True
                            final_hold_phase = phase
                            authority_reads[phase] += 1
                            if authority_reads[phase] == 2:
                                if scenario == f"{phase} control readiness lost during final authority read":
                                    control_unready = True
                                if phase == "approved" and scenario == "peer readiness lost during final authority read":
                                    peer_drift = True
                            if scenario == f"hold released during {phase} authority read":
                                hold_released = True
                            self.assertEqual(
                                command[4:],
                                ["--request-timeout=15s", "-n", "kube-system", "get", "helmrelease", "opennebula-csi", "-o", "json"],
                            )
                            observed = copy.deepcopy(bundle["helmRelease"])
                            if scenario == "live release enables snapshotter":
                                observed["spec"]["values"]["snapshotter"] = {
                                    "enabled": True, "image": frozen["images"]["csi-snapshotter"],
                                }
                            if scenario in ("release config redeployed during first CSI Pod census",
                                            "release config redeployed during inventory census"):
                                if redeployed:
                                    status = observed["status"]
                                    status["history"][0]["version"] = 5
                                    status["lastAttemptedConfigDigest"] = "sha256:" + "b" * 64
                                    status["history"][0]["configDigest"] = "sha256:" + "b" * 64
                                return json.dumps(observed)
                            if scenario == "live chart deployed RC4":
                                observed["status"]["history"][0]["chartVersion"] = "0.6.0-rc.4"
                            elif scenario == "live chart references a different source" or (rollout_drift and scenario == "approved chart drifts during hold read"):
                                observed["spec"]["chartRef"]["name"] = "other"
                            elif rollout_drift and scenario == "replacement chart drifts during hold read":
                                observed["status"]["history"][0]["chartVersion"] = "0.6.0-rc.4"
                            elif rollout_drift and scenario == "approved Flux values change during final hold":
                                observed["metadata"]["generation"] += 1
                                observed["status"]["observedGeneration"] = observed["metadata"]["generation"]
                                observed["spec"]["values"]["node"]["enabled"] = False
                            elif scenario == "wrong HelmRelease":
                                observed["metadata"]["name"] = "other"
                            elif scenario == "live chart attempted RC4":
                                observed["status"]["lastAttemptedRevision"] = "0.6.0-rc.4"
                            elif scenario == "live chart generation unobserved":
                                observed["metadata"]["generation"] += 1
                            elif authority_reads[phase] == 2 and scenario in (
                                f"{phase} release config redeployed", "approved Helm revision changed",
                            ):
                                status = observed["status"]
                                status["history"][0]["version"] = 5
                                if scenario.endswith("release config redeployed"):
                                    status["lastAttemptedConfigDigest"] = "sha256:" + "b" * 64
                                    status["history"][0]["configDigest"] = "sha256:" + "b" * 64
                            generation = observed["status"]["observedGeneration"]
                            observed["status"]["conditions"] = [
                                {"type": "Ready", "status": "Unknown", "reason": "Progressing",
                                 "observedGeneration": generation},
                                {"type": "Reconciling", "status": "True", "reason": "Progressing",
                                 "observedGeneration": generation},
                            ]
                            if scenario == "same-version preflight failed":
                                observed["status"]["conditions"].append(
                                    {"type": "Released", "status": "False", "reason": "UpgradeFailed",
                                     "observedGeneration": generation}
                                )
                            if scenario == "same-version attempt stalled":
                                observed["status"]["conditions"].append(
                                    {"type": "Stalled", "status": "True", "reason": "RetriesExceeded",
                                     "observedGeneration": generation}
                                )
                            return json.dumps(observed)
                        if "ds" in command:
                            readback = copy.deepcopy(ds)
                            if scenario == "template strict env missing":
                                del readback["spec"]["template"]["spec"]["containers"][0]["env"]
                            if scenario == "template in-cluster settings overridden":
                                readback["spec"]["template"]["spec"]["containers"][0]["env"].append({"name": "KUBERNETES_SERVICE_HOST", "value": "127.0.0.1"})
                            if scenario == "template HTTPS proxy configured":
                                readback["spec"]["template"]["spec"]["containers"][0]["env"].append({
                                    "name": "HTTPS_PROXY", "value": "http://proxy.invalid:3128",
                                })
                            if not mutate.called and last_pod_read == "approved":
                                if scenario == "final daemonset ready count fell":
                                    readback["status"]["numberReady"] = 2
                                elif scenario == "final daemonset available count fell":
                                    readback["status"]["numberAvailable"] = 2
                                elif scenario == "node DaemonSet terminates before delete":
                                    readback["metadata"]["deletionTimestamp"] = bundle["capturedAt"]
                            if template_drift or (mutate.called and scenario == "template changed"):
                                readback["spec"]["template"]["metadata"] = {"annotations": {"flux-change": "set"}}
                            if mutate.called:
                                if scenario == "strategy changed":
                                    readback["spec"]["updateStrategy"]["type"] = "RollingUpdate"
                                elif scenario == "daemonset replaced":
                                    readback["metadata"]["uid"] = "new-ds"
                                elif scenario in (
                                    "replacement readiness counters lag", "replacement counters lag until evidence expires",
                                ) and not sleeper.called:
                                    readback["status"].update(numberReady=2, numberAvailable=2, numberUnavailable=1)
                            return json.dumps(readback)
                        if "controllerrevision" in command:
                            self.assertIn("opennebula-csi-node-ds-new", command)
                            revision = copy.deepcopy(current)
                            if scenario == "template strict env missing":
                                del revision["data"]["spec"]["template"]["spec"]["containers"][0]["env"]
                            if scenario == "template in-cluster settings overridden":
                                revision["data"]["spec"]["template"]["spec"]["containers"][0]["env"].append({"name": "KUBERNETES_SERVICE_HOST", "value": "127.0.0.1"})
                            if scenario == "template HTTPS proxy configured":
                                revision["data"]["spec"]["template"]["spec"]["containers"][0]["env"].append({
                                    "name": "HTTPS_PROXY", "value": "http://proxy.invalid:3128",
                                })
                            if last_pod_read == "approved" and scenario == "node ControllerRevision terminates before delete":
                                revision["metadata"]["deletionTimestamp"] = bundle["capturedAt"]
                            if revision_drift or scenario == "foreign revision" or (mutate.called and scenario == "revision owner changed"):
                                revision["metadata"]["ownerReferences"][0]["uid"] = "foreign"
                            if mutate.called and scenario == "daemonset replaced":
                                revision["metadata"]["ownerReferences"][0]["uid"] = "new-ds"
                            return json.dumps(revision)
                        if command[5:] == ["get", "--raw", "/api/v1/nodes"]:
                            node_reads += 1
                            phase = ("replacement" if mutate.called else "final") if pending_final_node_census else None
                            pending_final_node_census = False
                            nodes = [node_observation(name, phase) for name in ("0", "1", "2")]
                            metadata = {"resourceVersion": str(40 + node_reads)}
                            if scenario == "initial Node census is partial":
                                metadata["continue"] = "next-page"
                            if scenario == "initial Node census repeats peer":
                                nodes.append(copy.deepcopy(nodes[-1]))
                            return json.dumps({"apiVersion": "v1", "kind": "NodeList", "metadata": metadata,
                                               "items": [item for item in nodes if item is not None]})
                        if command[5:7] == ["get", "node"] and scenario.endswith("peer readiness rotates"):
                            name = command[7]
                            node_reads += name == "0"
                            phase = ("replacement" if mutate.called else "final") if pending_final_node_census else None
                            observed = node_observation(name, phase)
                            if name == "1" and phase and scenario == f"{phase} peer readiness rotates":
                                rotating_ready_peer = "2"
                            return json.dumps(observed)
                        if "pod" in command:
                            self.assertIn("plugin-0", command)
                            self.assertGreaterEqual(node_reads, 3 if mutate.called else 2)
                            observed = copy.deepcopy(replacement[0] if mutate.called else old[0])
                            if mutate.called and scenario == "replacement strict env missing":
                                del observed["spec"]["containers"][0]["env"]
                            if mutate.called and scenario == "replacement credential mount missing":
                                del observed["spec"]["containers"][0]["volumeMounts"]
                            if mutate.called and scenario == "replacement proxy from ConfigMap":
                                observed["spec"]["containers"][0]["env"].append({
                                    "name": "https_proxy",
                                    "valueFrom": {"configMapKeyRef": {"name": "routing", "key": "proxy"}},
                                })
                            phase = "replacement" if mutate.called else "approved"
                            last_pod_read = phase
                            if pod_drift:
                                observed["metadata"]["resourceVersion"] = "33"
                                if "unready" in scenario:
                                    observed["status"]["conditions"][0]["status"] = "False"
                                else:
                                    observed["metadata"]["deletionTimestamp"] = bundle["capturedAt"]
                            if scenario == f"revision drift during {phase} pod read":
                                revision_drift = True
                            if scenario == f"node drift during {phase} pod read":
                                node_drift = True
                            if not mutate.called:
                                phase = "approved pod"
                            if scenario == f"{phase} became unready":
                                observed["status"]["conditions"][0]["status"] = "False"
                            if scenario == f"{phase} started terminating":
                                observed["metadata"]["deletionTimestamp"] = bundle["capturedAt"]
                            if scenario == f"{phase} UID changed":
                                observed["metadata"]["uid"] = "unexpected-pod"
                            if mutate.called and scenario == "replacement owner changed":
                                observed["metadata"]["ownerReferences"][0]["uid"] = "other"
                            if mutate.called and scenario == "replacement revision changed":
                                observed["metadata"]["labels"]["controller-revision-hash"] = "other"
                            if mutate.called and scenario == "replacement runtime digest changed":
                                observed["status"]["containerStatuses"][0]["imageID"] = "registry/driver@sha256:" + "1" * 64
                            last_pod_observation = observed
                            return json.dumps({"apiVersion": "v1", "kind": "Pod", **observed})
                        self.assertIn("pods", command)
                        if not combined and scenario == "release config redeployed during first CSI Pod census":
                            redeployed = True
                        census = copy.deepcopy(replacement if mutate.called else old)
                        if combined:
                            census[0] = copy.deepcopy(last_pod_observation)
                            if scenario == "target changed during final census":
                                census[0]["metadata"]["resourceVersion"] = "35"
                            if mutate.called:
                                if scenario == "replacement final peer unready":
                                    census[1]["status"]["conditions"][0]["status"] = "False"
                                elif scenario == "replacement final peer terminating":
                                    census[1]["metadata"]["deletionTimestamp"] = "2026-06-27T00:30:00Z"
                                elif scenario == "replacement final peer missing":
                                    census.pop()
                                elif scenario == "replacement final peer unowned":
                                    census[1]["metadata"]["ownerReferences"][0]["uid"] = "other"
                                elif scenario == "replacement final peer UID ambiguous":
                                    census[1]["metadata"]["uid"] = census[0]["metadata"]["uid"]
                                elif scenario == "replacement final peer replaced":
                                    census[1]["metadata"].update(uid="replacement-peer", resourceVersion="35")
                                    census[1]["metadata"]["labels"]["controller-revision-hash"] = "ds-new"
                            if not mutate.called and scenario == "peer metadata changes between censuses":
                                census[1]["metadata"].update(resourceVersion="35", annotations={"fixture.example/observed": "true"})
                            if not mutate.called and scenario == "peer replaced between censuses":
                                census[1]["metadata"].update(uid="replacement-peer", resourceVersion="35")
                        if not mutate.called and last_pod_read == "approved":
                            if peer_drift or scenario == "final peer pod unready":
                                census[1]["status"]["conditions"][0]["status"] = "False"
                            elif scenario == "final peer pod missing":
                                census.pop()
                            elif scenario == "final peer pod unowned":
                                census[1]["metadata"]["ownerReferences"][0]["uid"] = "other"
                            elif scenario == "peer goes unready during consumer read" and consumer_reads == 2:
                                census[1]["status"]["conditions"][0]["status"] = "False"
                        return json.dumps({"items": census + control_items})

                    def delete_fixture(command, **kwargs):
                        if scenario != "execute":
                            return
                        child = run_fixture([sys.executable, "-c", raw_delete, *command[5:]],
                                            input=kwargs["input"], text=True, stdout=subprocess.PIPE,
                                            check=True, timeout=kwargs["timeout"])
                        if kwargs.get("stdout") is None:
                            sys.stdout.write(child.stdout)
                        return child

                    with (
                        patch("sys.argv", argv + ([] if scenario == "dry run" else ["--execute"])),
                        patch("supervise_rollout.subprocess.check_output", side_effect=output),
                        patch("supervise_rollout.subprocess.run", side_effect=delete_fixture) as mutate,
                        patch("supervise_rollout.dt", SimpleNamespace(datetime=FixtureClock, timezone=dt.timezone)),
                        patch("supervise_rollout.time.sleep") as sleeper,
                        redirect_stdout(io.StringIO()) as out,
                        redirect_stderr(io.StringIO()) as stderr,
                    ):
                        def acknowledged_delete():
                            mutate.assert_called_once()
                            record = json.loads(stderr.getvalue().splitlines()[0])
                            self.assertEqual(record["kind"], "OpenNebulaFuseDeletion/v1")
                            self.assertEqual(record["cluster"], "hpldb")
                            self.assertEqual(record["clusterUID"], "fixture-lab-uid")
                            self.assertEqual(record["candidateSHA256"], approved["candidateSHA256"])
                            self.assertEqual(record["drainSHA256"], hashlib.sha256(
                                json.dumps(approved, sort_keys=True, separators=(",", ":")).encode()
                            ).hexdigest())
                            self.assertEqual(record["nodeUID"], "node-0")
                            self.assertEqual(record["pod"], "plugin-0")
                            self.assertEqual(record["revision"], "ds-new")
                            self.assertEqual(record["daemonSetUID"], ds["metadata"]["uid"])
                            if scenario == "execute":
                                authority = [
                                    [resource["metadata"]["uid"], resource["metadata"]["generation"], resource["spec"]]
                                    for resource in (bundle["controller"], bundle["inventory"], bundle["helmRelease"], ds)
                                ] + [["0.6.0-rc.1.one.7.4.2", 4, "sha256:" + "a" * 64]]
                                chart, repository = (bundle["chartSource"][key] for key in ("helmChart", "gitRepository"))
                                artifact = chart["status"]["artifact"]
                                authority.extend([
                                    ["rc1-chart", 1, chart["spec"]],
                                    [artifact["revision"], "sha256:" + "6" * 64, artifact["path"], artifact["url"]],
                                    ["rc1-repository", 1, repository["spec"]],
                                ])
                                self.assertEqual(record["authoritySHA256"], hashlib.sha256(
                                    json.dumps(authority, sort_keys=True, separators=(",", ":")).encode()
                                ).hexdigest())
                            self.assertEqual(record["deleteOptions"], json.loads(mutate.call_args.kwargs["input"]))
                            self.assertEqual(record["authorizedAt"], (started + dt.timedelta(seconds=5)).isoformat())
                            self.assertEqual(record["acknowledgedAt"], record["authorizedAt"])

                        if scenario in bad_candidates or scenario in live_evidence_errors:
                            errors = bad_candidates | live_evidence_errors
                            modes = (["--check-inventory-fio"],) if errors[scenario] == "requires the exact RC1 candidate" else ([], ["--execute"])
                            for mode in modes:
                                with patch("sys.argv", argv + mode):
                                    with self.assertRaisesRegex(ValueError, errors[scenario]):
                                        main()
                            mutate.assert_not_called()
                            self.assertEqual(out.getvalue(), "")
                            continue
                        if scenario in ("foreign revision", "wrong approval", "malformed mount namespace"):
                            with self.assertRaisesRegex(ValueError, "not owned|approval missing|mount/process inspection malformed"):
                                main()
                            mutate.assert_not_called()
                            continue
                        if scenario in before_delete_errors:
                            with self.assertRaisesRegex(ValueError, before_delete_errors[scenario]):
                                main()
                            mutate.assert_not_called()
                            self.assertEqual(out.getvalue(), "")
                            self.assertEqual(stderr.getvalue(), "")
                            continue
                        if scenario in post_delete_interruptions:
                            with self.assertRaises(post_delete_interruptions[scenario]):
                                main()
                            acknowledged_delete()
                            self.assertEqual(out.getvalue(), "")
                            self.assertEqual(len(stderr.getvalue().splitlines()), 1)
                            continue
                        if scenario in post_delete_errors:
                            with self.assertRaisesRegex(ValueError, post_delete_errors[scenario]):
                                main()
                            acknowledged_delete()
                            self.assertEqual(out.getvalue(), "")
                            if scenario in (
                                "slow replacement", "replacement proof expires during final census",
                                "replacement counters lag until evidence expires",
                            ):
                                stopped = json.loads(stderr.getvalue().splitlines()[1])
                                self.assertTrue(stopped["executed"])
                                self.assertFalse(stopped["replacementVerified"])
                                self.assertNotIn("replacementUID", stopped)
                                self.assertEqual(stopped["deleteOptions"]["preconditions"],
                                                 {"uid": "approved-0", "resourceVersion": "10"})
                                self.assertEqual(stopped["observedNodePods"], [{
                                    "name": "plugin-0", "uid": "replacement-0", "resourceVersion": "21",
                                    "revision": "ds-new", "phase": "Running", "ready": True, "terminating": False,
                                }])
                                self.assertIn("retain the rollout freeze, consumer holds", stopped["nextGate"])
                            else:
                                self.assertEqual(len(stderr.getvalue().splitlines()), 1)
                            continue
                        main()
                        action = json.loads(out.getvalue())
                        self.assertEqual(
                            action["deleteOptions"]["preconditions"],
                            {"uid": "approved-0", "resourceVersion": "10"},
                        )
                        self.assertEqual(action["deleteOptions"]["gracePeriodSeconds"], 30)
                        if scenario == "dry run":
                            mutate.assert_not_called()
                            self.assertFalse(action["executed"])
                            self.assertEqual(stderr.getvalue(), "")
                        else:
                            acknowledged_delete()
                            self.assertEqual(len(stderr.getvalue().splitlines()), 1)
                            delete = mutate.call_args
                            self.assertEqual(delete.args[0][5:], ["delete", "--raw", "/api/v1/namespaces/kube-system/pods/plugin-0", "-f", "-"])
                            self.assertEqual(json.loads(delete.kwargs["input"]), action["deleteOptions"])
                            self.assertEqual(action["replacementUID"], "replacement-0")
                            if scenario == "replacement readiness counters lag":
                                sleeper.assert_called_once_with(5)


    def test_opennebula_742_rc1_is_refused_outside_hpldb(self):
        from supervise_rollout import main
        from upgrade_evidence import TARGETS

        candidate, _ = rc1_evidence(self.candidate, self.bundle)
        with tempfile.TemporaryDirectory() as directory:
            c = Path(directory) / "candidate.json"
            c.write_text(json.dumps(candidate))
            for context in TARGETS:
                if context == "hpldb":
                    continue
                for execute in ([], ["--execute"]):
                    with (
                        self.subTest(context=context, execute=bool(execute)),
                        patch("sys.argv", [
                            "supervise_rollout.py", "--context", context, "--node", "0",
                            "--candidate", str(c), "--drain", str(c), *execute,
                        ]),
                        patch("supervise_rollout.subprocess.check_output") as read,
                        patch("supervise_rollout.subprocess.run") as mutate,
                    ):
                        with self.assertRaisesRegex(ValueError, "7.4.2 RC1 supervised rollout requires hpldb"):
                            main()
                        read.assert_not_called()
                        mutate.assert_not_called()


class ChartPromotionTest(unittest.TestCase):
    def test_only_chart_metadata_is_ignored(self):
        from promote_chart import normalized

        original = "metadata:\n  labels:\n    helm.sh/chart: opennebula-csi-0.6.0-rc.1\nspec:\n  image: registry/image@sha256:abc\n  startupProbe:\n    failureThreshold: 60\n"
        self.assertEqual(
            normalized(original), normalized(original.replace("0.6.0-rc.1", "0.6.0"))
        )
        self.assertNotEqual(
            normalized(original),
            normalized(original.replace("failureThreshold: 60", "failureThreshold: 1")),
        )
        self.assertNotEqual(
            normalized(original),
            normalized(original.replace("sha256:abc", "sha256:other")),
        )


class PromoteCLITest(unittest.TestCase):
    setUp = EvidenceTest.setUp

    def test_actual_cli_uses_one_sealed_lookup_fixture_and_packages_original_template(
        self,
    ):
        import shutil
        import tarfile
        from upgrade_evidence import validate_receipt

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            shutil.copytree(Path(__file__).resolve().parents[1] / "helm", root / "helm")
            chart_values = root / "helm/opennebula-csi/values.yaml"
            legacy_values = yaml.safe_load(chart_values.read_text())
            legacy_values["snapshotter"]["image"] = "registry.example/snapshotter:legacy"
            chart_values.write_text(yaml.safe_dump(legacy_values, sort_keys=False))

            def git(*args):
                return subprocess.check_output(
                    ["git", "-C", str(root), *args], text=True
                ).strip()

            git("init", "-q")
            git(
                "-c",
                "user.name=fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "add",
                "helm",
            )
            git(
                "-c",
                "user.name=fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-qm",
                "offline fixture",
            )
            candidate = copy.deepcopy(self.candidate)
            candidate["chartVersion"] = yaml.safe_load(
                (root / "helm/opennebula-csi/Chart.yaml").read_text()
            )["version"]
            candidate["sourceCommit"] = git("rev-parse", "HEAD")
            candidate["sourceTree"] = git("rev-parse", "HEAD^{tree}")
            # Package contract: promotion seals its lookup fixture only for
            # the render comparison and must ship every template exactly as
            # committed, so the packaged webhook keeps the source chart's
            # existing-Secret lookup rather than the injected fixture.
            source_prefix = "helm/opennebula-csi/templates/"
            source_commit = candidate["sourceCommit"]
            source_paths = git(
                "ls-tree", "-r", "--name-only", "-z", source_commit, "--", source_prefix
            ).split("\0")
            expected = {
                path.removeprefix(source_prefix): subprocess.check_output(
                    ["git", "-C", str(root), "show", f"{source_commit}:{path}"]
                )
                for path in source_paths
                if path
            }
            for name in [
                "opennebula-csi",
                "csi-provisioner",
                "csi-attacher",
                "csi-resizer",
                "csi-node-driver-registrar",
                "liveness-probe",
                "csi-snapshotter",
            ]:
                candidate["images"][name] = "registry/" + name + "@sha256:" + "a" * 64
            candidate["images"]["inventory-controller"] = candidate["images"]["opennebula-csi"]
            binding = hashlib.sha256(
                json.dumps(candidate, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            receipt = {
                "kind": "OpenNebulaNativeQualification/v1",
                "sourceCommit": candidate["sourceCommit"],
                "sourceTree": candidate["sourceTree"],
                "images": candidate["images"],
                "candidateSHA256": binding,
                # Follows the chart under test, so a target-qualified Chart.yaml
                # version keeps this fixture on the patch it names.
                "providerVersion": parse_release_tag(
                    "v" + candidate["chartVersion"]
                ).target
                or "7.4.0",
                "approval": {
                    "operator": "OFFLINE FIXTURE",
                    "changeReference": "TEST ONLY",
                },
                "clusters": {},
            }
            for i, (cluster, count, minor) in enumerate(
                [("hpldb", 3, "1.36"), ("hplsvc", 10, "1.35"), ("bravo", 13, "1.35")]
            ):
                bundle = copy.deepcopy(self.bundle)
                set_control_pod_images(bundle, candidate["images"])
                bundle["helmRelease"]["status"]["lastAttemptedRevision"] = candidate[
                    "chartVersion"
                ]
                bundle["cluster"] = cluster
                bundle["clusterUID"] = cluster
                bundle["candidateSHA256"] = binding
                bundle["kubernetesVersion"] = "v" + minor + ".2"
                day = i * 2 + 1
                bundle["capturedAt"] = f"2026-01-{day + 1:02d}T00:00:00+00:00"
                for key in [
                    "desiredNumberScheduled",
                    "updatedNumberScheduled",
                    "numberReady",
                    "numberAvailable",
                ]:
                    bundle["daemonset"]["status"][key] = count
                prototype = bundle["nodePods"]["items"][0]
                bundle["nodePods"]["items"] = [
                    copy.deepcopy(prototype) for _ in range(count)
                ]
                for n, pod in enumerate(bundle["nodePods"]["items"]):
                    pod["metadata"]["uid"] = f"pod-{n}"
                    pod["spec"]["nodeName"] = str(n)
                    names = ("opennebula-csi", "csi-node-driver-registrar", "liveness-probe")
                    pod["spec"]["containers"] = [
                        {"name": name, "image": candidate["images"][name]} for name in names
                    ]
                    pod["status"]["containerStatuses"] = [
                        {"name": name, "imageID": candidate["images"][name], "ready": True} for name in names
                    ]
                gates = [
                    "createDelete",
                    "attachDetach",
                    "attachedExpandReattach",
                    "cloneResponseLoss",
                    "cephfsRecovery",
                    "lookupFaults",
                    "quarantinePreserved",
                    "fuseDrain",
                    "detachedGrowthRejected",
                    "diskSnapshotsRejected",
                ]
                receipt["clusters"][cluster] = {
                    "result": "passed",
                    "observationStartedAt": f"2026-01-{day:02d}T00:00:00+00:00",
                    "observationEndedAt": bundle["capturedAt"],
                    "disposableVolumesOnly": True,
                    "readback": bundle,
                    "tests": {
                        g: {
                            "result": "passed",
                            "commands": ["OFFLINE FIXTURE"],
                            "backendReceiptsSHA256": "a" * 64,
                            "artifactURI": "fixture:NOT-NATIVE",
                        }
                        for g in gates
                    },
                }
            validate_receipt(receipt, candidate, True)
            for cluster in ("hpldb", "hplsvc", "bravo"):
                substituted = copy.deepcopy(receipt)
                foreign = "hplsvc" if cluster == "hpldb" else "hpldb"
                readback = copy.deepcopy(receipt["clusters"][foreign]["readback"])
                readback["capturedAt"] = receipt["clusters"][cluster]["readback"]["capturedAt"]
                substituted["clusters"][cluster]["readback"] = readback
                with self.assertRaisesRegex(ValueError, "readback cluster differs"):
                    validate_receipt(substituted, candidate, True)
            c = root / "candidate.json"
            r = root / "native.json"
            c.write_text(json.dumps(candidate))
            r.write_text(json.dumps(receipt))
            result = subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).with_name("promote_chart.py").resolve()),
                    "--candidate",
                    str(c),
                    "--receipt",
                    str(r),
                    "--version",
                    "0.6.0",
                    "--output",
                    str(root / "out"),
                ],
                cwd=root,
                text=True,
                capture_output=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            with tarfile.open(root / "out/opennebula-csi-0.6.0.tgz") as archive:
                prefix = "opennebula-csi/templates/"
                members = [
                    member
                    for member in archive.getmembers()
                    if member.name.startswith(prefix)
                ]
                names = [member.name.removeprefix(prefix) for member in members]
                self.assertEqual(len(names), len(set(names)), "duplicate template members")
                self.assertIn("last-node-preference-webhook.yaml", names)
                self.assertEqual(set(names), set(expected))
                for name, member in zip(names, members):
                    self.assertTrue(member.isfile(), name)
                    with archive.extractfile(member) as packaged:
                        self.assertEqual(packaged.read(), expected[name], name)
                values = yaml.safe_load(
                    archive.extractfile("opennebula-csi/values.yaml")
                )
                self.assertTrue(
                    all(
                        v["digest"].startswith("sha256:")
                        for v in values["sidecarImages"].values()
                    )
                )
                self.assertEqual(values["snapshotter"]["image"], "")
            default_rendered = subprocess.check_output(
                ["helm", "template", "fixture", str(root / "out/opennebula-csi-0.6.0.tgz"),
                 "--set", "credentials.existingSecret.name=fixture"], text=True
            )
            default_ctrl = next(o for o in yaml.safe_load_all(default_rendered) if o and o.get("kind") == "StatefulSet")
            self.assertNotIn("csi-snapshotter", {c["name"] for c in default_ctrl["spec"]["template"]["spec"]["containers"]})
            rendered = subprocess.check_output(
                ["helm", "template", "fixture", str(root / "out/opennebula-csi-0.6.0.tgz"),
                 "--set", "credentials.existingSecret.name=fixture",
                 "--set", "featureGates.cephfsSnapshots=true"], text=True
            )
            controller = next(o for o in yaml.safe_load_all(rendered) if o and o.get("kind") == "StatefulSet")
            containers = controller["spec"]["template"]["spec"]["containers"]
            images = {c["name"]: c["image"] for c in containers}
            self.assertEqual(images["csi-snapshotter"], candidate["images"]["csi-snapshotter"])


class CandidateGuardTest(unittest.TestCase):
    def test_only_structured_registry_absence_permits_new_candidate(self):
        from guard_candidate_publication import assert_manifest_absent

        for status in (200, 401, 403, 500):
            with patch(
                "guard_candidate_publication.fetch", return_value=(status, {}, b"")
            ):
                with self.assertRaises((ValueError, KeyError)):
                    assert_manifest_absent("ghcr.io", "fixture", "v0.6.0-rc.1")
        with patch("guard_candidate_publication.fetch", return_value=(404, {}, b"")):
            assert_manifest_absent("ghcr.io", "fixture", "v0.6.0-rc.1")


if __name__ == "__main__":
    unittest.main()
