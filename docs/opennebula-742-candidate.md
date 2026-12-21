# OpenNebula 7.4.2 candidate

OpenNebula `7.4.2` (including `7.4.2-1` numeric package-revision variants) is the active compatibility target maintained on the `v7.4.2` branch (`v<opennebula-host-version>` branching convention for host-version lines going forward). `v0.6.0-rc.1.one.7.4.2` is the first candidate prepared for OpenNebula 7.4.2, built on the RC4 source. This note describes provider compatibility, inventory status writes, and candidate identity. The [changelog](../CHANGELOG.md) covers the additional provider and recovery safeguards. Everything here is source and local-test evidence. No native OpenNebula 7.4.2 qualification, publication, rollout or cluster action is part of this work, and no direct OpenNebula host action was taken.

This document uses two words with different meanings. A path is **admitted** on a provider patch when the driver's runtime gate permits it there. A patch is **qualified** only after native verification with recorded receipts. Admitting 7.4.2 is a runtime decision based on a source audit. It does not mean 7.4.2, or any deployment running it, is qualified.

Qualification is per exact provider patch. A 7.4.0 receipt does not qualify 7.4.2, and a 7.4.2 receipt will not qualify a later patch.

## Node inventory after rc.7

Every node tick takes one short VM pool snapshot to resolve identities. For each matching VM, the controller requests its template and current history using `one.vmpool.infoextended` with both bounds set to the VM ID. It requires one matching VM and verifies placement against the system datastore pool. Routine inventory no longer downloads every historical placement of a long-lived VM. CSI safety checks that require full history retain their point reads.

The node tick has a 27-second limit. Up to three readers each have four seconds from dequeue, including retries and decoding. Reads stop five seconds before the tick deadline to leave time for serial Kubernetes writes. A late response cannot refresh the heartbeat or clear topology. A contradictory VM identity or invalid placement clears controller-owned topology. The controller checks live Node UIDs and inventory mappings before publication and batches diagnostics once per tick. Results are never reused across ticks.

For a failed read, check `opennebula_csi_inventory_node_sync_failures_total` by `reason`. The first transient tick logs a warning. The second consecutive failure sends an aggregate Sentry event, with further captures limited to one every 15 minutes until recovery. A provider timeout carries `operation=sync_nodes`, `error_reason=opennebula_transport_transient`, `rpc_method` and `stage`. Integrity conflicts report immediately. During rollout, check the observed time, host, system datastore, topology and hotplug diagnosis against the provider. Verify healthy observations advance within the five-minute heartbeat plus one tick.

## rc.7 stability changes

The planned `v0.6.0-rc.7.one.7.4.2` candidate needs its own native receipts. The identity table below records the original RC1 baseline.

- CephFS checks the backend subpath before deletion or resize. [Recovery](cephfs-recovery.md#rc7-recovery-checks) protects transport settings and stored monitor endpoints for legacy kernel sessions.
- Controller operations belong to the leadership term that admitted them. Lock waits honor cancellation, and compare-and-swap prevents an old cooldown clear from removing a newer cooldown.
- Sentry uses bounded error classes and fingerprints. Debouncing transient API and inventory synchronization failures reduces duplicate reports.
- Spark CI and release verification run six driver race shards on `spark-ci` with Go 1.27.4 and `GOTOOLCHAIN: local`. Staging runs on `spark-build`, while qualification and promotion use `spark`. The candidate image publication job remains on `ubuntu-latest`.

## Candidate identity

| Field | Value |
|---|---|
| Intended release tag | `v0.6.0-rc.1.one.7.4.2` |
| Base source | RC4, commit `600b8621818fec0c0f812a7e006ac70c86db7858` (tag `v0.6.0-rc.4`) |
| Future stable line | `v0.6.0` |

The chart fields are in [Chart.yaml](../helm/opennebula-csi/Chart.yaml) and the default image tag is in [values.yaml](../helm/opennebula-csi/values.yaml). `bash hack/validate-chart-version-alignment.sh v0.6.0-rc.1.one.7.4.2` checks all three against the tag.

Two points need attention before publication and activation:

- Semantic-version ordering places this candidate above the old `0.6.0-rc.1` and below `0.6.0-rc.2` through `0.6.0-rc.4`, because the second prerelease identifier is `1`. A Helm or Flux range that admits release candidates would still select RC4. Activation must pin this exact chart version and image digest.
- The release workflow trigger `v*.*.*-rc.*` matches the tag. The [publication guard](../hack/guard_candidate_publication.py) accepts this candidate format. The [native receipt checker](../hack/upgrade_evidence.py) requires the receipt's observed patch to match the target encoded in the candidate tag.

## Upstream evidence

OpenNebula 7.4.2 is an Enterprise Edition maintenance release. Its source is not in the public repository: there is no `release-7.4.2` tag. The audit therefore rests on the immutable public commits below, plus the public release notes.

| Evidence | Reference |
|---|---|
| Provider readback | The supplied `one.system.version` readback returned exactly `7.4.2`. |
| 7.4.0 source | [`fe684f0c`](https://github.com/OpenNebula/one/tree/fe684f0c433aacf574504fc297c9fced09cdd955), tag `release-7.4.0` |
| 7.4.1 source | [`108d8922`](https://github.com/OpenNebula/one/tree/108d8922c2073b0950281bc3f8ed86782e527fff), tag `release-7.4.1` |
| Public 7.4 branch head | [`a6bd64d6`](https://github.com/OpenNebula/one/commit/a6bd64d67792c353cc5f51ec808226f507775863), branch `one-7.4`. Its only parent is the 7.4.1 tag. It changes nine version files and nothing else, and [reports `7.4.2`](https://github.com/OpenNebula/one/blob/a6bd64d67792c353cc5f51ec808226f507775863/include/NebulaService.h#L151-L154). |
| 7.4.2 release notes | [Resolved issues in 7.4.2](https://docs.opennebula.io/7.4/software/release_information/release_notes/resolved_issues_742/), 76 issues |
| 7.4.1 release notes | [Resolved issues in 7.4.1](https://docs.opennebula.io/7.4/software/release_information/release_notes/resolved_issues_741/), including #7427 |

The public branch head is 7.4.1 code with a 7.4.2 version string. It is the closest immutable public source for 7.4.2, not the Enterprise release itself.

Detailed provider context, lab topology, identifiers and readback are retained only in controlled evidence.

### Release-note fixes

Of the 76 issues listed for 7.4.2, 62 have a public fix on `master` at [`1afb6bf0`](https://github.com/OpenNebula/one/tree/1afb6bf0290a5ada6f0d1fc32aadc59954d97b38). None of those commits changes disk attach, detach, resize, image state or the Ceph and LVM attach and resize drivers. The ones that touch the core or storage drivers are:

| Issue | Public commit | Area |
|---|---|---|
| #8163 | `66ff2dfb0` | Live migration of `fs_lvm_ssh` thin volumes |
| #8092 | `7018e274f` | Reject live datastore migration of VMs with system snapshots |
| #8226 | `7e57bf3cd` | LVM backup snapshot cleanup |
| #8203 | `a4d4ca0c1` | oVirt API disk size reporting only, despite its title |
| #8201, #8214, #8249 | `a7e6fa1e8`, `dfd6b3da7`, `fe5db114e` | VNC port release, NIC context, interactive backup checks |
| #8183, #8191 | `6d2422604`, `c869d8566` | Quota fallbacks and migration quota rollback |
| #7402 | `44b3d83cb` | NetApp provisioning |

Fix #8203 reads the VM disk size for an attached persistent disk because the image size can lag it. That matches the detach-time update described below.

Fourteen issues have no public commit: #8096, #7342, #8111, #8170, #8061, #8131, #8128, #7591, #7728, #8025, #8078, #8146, #8147 and #8228. Their titles cover OneSwap, Veeam, OneForm, OneKS, FireEdge, documentation and a virtual network update. Titles are not source evidence, so these remain unverified.

### Provider contract

The comparison is between the 7.4.0 tag and the public 7.4 branch head.

| Driver dependency | Upstream source | Change from 7.4.0 |
|---|---|---|
| Version reply | [`SystemAPI.cc`](https://github.com/OpenNebula/one/blob/a6bd64d67792c353cc5f51ec808226f507775863/src/rm/api/SystemAPI.cc#L24) returns `code_version` | Literal value only |
| Attach dispatch, state machine and failure handling | `DispatchManagerActions.cc`, `LifeCycleStates.cc`, `TransferManager.cc` | Byte-identical |
| Image ownership and state, persistent attach template | `Image.cc`, `ImagePool.cc`, `ImageManagerActions.cc` | Byte-identical |
| Ceph attach and resize drivers | `tm_mad/ceph/ln`, `tm_mad/ceph/resize`, `vmm_mad/remotes/kvm/attach_disk` | Byte-identical |
| Growth completion | [`LifeCycleStates.cc`](https://github.com/OpenNebula/one/blob/a6bd64d67792c353cc5f51ec808226f507775863/src/lcm/LifeCycleStates.cc#L2478) updates the image size only for target `NONE` | Byte-identical |
| Detach completion | [`VirtualMachinePool.cc`](https://github.com/OpenNebula/one/blob/a6bd64d67792c353cc5f51ec808226f507775863/src/vm/VirtualMachinePool.cc#L1046-L1057) | Adds fix #7427: a successful detach of a persistent disk sets the image size when `SIZE` exceeds `ORIGINAL_SIZE`. Running and powered-off detach both use this path. |
| VM termination | [`VirtualMachineDisk.cc`](https://github.com/OpenNebula/one/blob/a6bd64d67792c353cc5f51ec808226f507775863/src/vm/VirtualMachineDisk.cc#L1131-L1152) sets the image size when `SIZE` exceeds `ORIGINAL_SIZE` | Unchanged in this function |
| LVM resize | [`tm_mad/lvm/resize`](https://github.com/OpenNebula/one/blob/a6bd64d67792c353cc5f51ec808226f507775863/src/tm_mad/lvm/resize#L44-L52) extends by the difference from the actual volume size | Copyright line only |
| Other VM and image API handlers | `VirtualMachineAPI.cc`, `ImageAPI.cc` | Backup and VM group checks, and the `one.image.restore` return code |
| Remaining storage driver changes | `tm_mad/lib`, `datastore_mad/remotes/lvm*` | Backup, confinement and datastore path handling |

### Go SDK pin

The [GoCA pin](../go.mod) stays at the 7.4.1 tag commit. The `src/oca/go` tree is identical at the 7.4.1 tag and the public 7.4 branch head (`1c48de3bb044789ddfee55f69d202d1039d0e86c`).

## Driver behavior by provider version

Each version check reads `one.system.version` directly.

| Version reply | Provider preflight version check | `NONE`-target growth | `SYSTEM`/`SELF` growth and restoration growth | Ceph replacement attach, readback and release |
|---|---|---|---|---|
| `7.4.0` | Passes | Allowed | Denied with `FailedPrecondition` | Allowed |
| `7.4.1` | Passes | Allowed | Allowed | Denied |
| `7.4.2` (including `7.4.2-1` numeric package-revision variants) | Passes | Allowed | Allowed | Allowed (`7.4.2` / `7.4.2-1` patch normalization) |
| Canonical `7.4.N`, N of 3 or more within the unsigned 64-bit range | Passes | Allowed | Allowed by the existing 7.4.1+ rule | Denied |
| Other replies with a trimmed `7.4.` prefix, such as `7.4.foo`, `7.4.2-ee` or a padded `7.4.2` | Passes | Denied | Denied | Denied |
| Replies without a trimmed `7.4.` prefix, or a failed lookup | Fails | Denied | Denied | Denied |

The startup preflight command accepts any reply beginning with `7.4.` after trimming whitespace. A failed version check fails preflight. The controller's log-only `testConnectivity` helper has no startup caller. CSI `Probe` always returns `Ready`, including when the provider check fails.

Two rules apply, and they differ on purpose:

- **Growth** keeps the [provider growth prerequisite](opennebula-74-upgrade.md#provider-growth-metadata-prerequisite-2026-11-13). It depends on one upstream fix that later patches retain, so it accepts any canonical 7.4 patch from 1 upward (including numeric `-revision` variants such as `7.4.2-1`). This candidate does not change that rule. It adds explicit 7.4.2 regressions.
- **Ceph replacement attach** (`pkg/csi/opennebula/provider_version.go`) admits `7.4.0`, `7.4.2`, and canonical numeric package-revision variants (`7.4.2-1`). Non-matching patches (`7.4.1`, `7.4.3`), `7.4.2-0`, `7.4.2-ee`, and padded forms are denied. Adding a patch requires a new audit. Qualification evidence scripts preserve raw `7.4.2-1` observations verbatim while matching base patch `7.4.2` against `.one.7.4.2` tags.

The allowlist covers [Publish after Node replacement](ceph-same-node-recovery.md#publish-after-node-replacement): the settled-absence check before a marked attach, marker readback, accepted-detach verification, retired-source verification and destination-absence verification. The existing proof checks behind the gate are unchanged. Same-node automatic retention has no version gate and is unchanged.

RC4 denies every one of these gated paths on a 7.4.2 provider. That matters for a component rollback: returning the controller to RC4 while the provider reports 7.4.2 removes Publish after Node replacement, settlement of a pending marked attempt, and convergence of a stale VolumeAttachment after a same-name Node replacement. Those operations then fail closed with an attachment-evidence error until a driver that admits 7.4.2 is restored. Attach and detach on an unchanged Node and same-node automatic retention have no version gate and are not affected by the rollback.

A pending replacement attempt recorded on 7.4.0 can be settled after the provider reports 7.4.2. Its proof is the marker on the provider disk and the recorded attempt, neither of which depends on the version.

## Supported paths

These paths are admitted at runtime on 7.4.2, supported by the source audit and covered by local protocol tests. None is natively qualified, and each still needs native proof. See [unresolved paths](#unresolved-paths) for what the available lab can verify.

- Persistent `SYSTEM`/`SELF` attach, attached growth, detach and reattach. Growth and restoration growth are admitted on 7.4.2. Source review shows the image size is updated at detach, so a reattach should start at the grown size.
- Ceph RBD single-writer Publish after same-name Node replacement, including lost attach replies, a distinct replacement VM, abandoned attempts and stale VolumeAttachment convergence.
- Ceph and other `NONE`-target growth, unchanged from 7.4.0.
- Create, delete, clone, CephFS, inventory and provider error mapping. No version-specific code applies to them.

Fresh disk clones recheck native source capacity and eligible destination free space at each dispatch attempt, then refresh Kubernetes datastore admission and selected-node topology before dispatch. Fresh clone requests fail if the verified growth marker exceeds native source capacity. The CSI controller serializes disk clones with source expansion in the same driver process. Source size, datastore capacity and provider dispatch are separate observations. The target still requires independent lineage and capacity readback.

## Unresolved paths

1. **Enterprise source.** The 7.4.2 Enterprise source and the fourteen fixes listed above cannot be reviewed publicly. Native verification is needed to confirm attach, detach, resize and reattach behavior.
2. **What hplzdev can verify.** The available lab is Ceph-only with persistent `NONE`-target disks. It can exercise Ceph single-writer recovery after Node replacement and `NONE`-target growth and reattach.
3. **`SYSTEM`/`SELF` growth and reattach.** The existing growth guard already admits explicit growth and restoration growth on a canonical `7.4.1` reply, including in RC4. A deployment that moves from `7.4.0` to `7.4.2` becomes eligible for both under that same rule. Positive native LVM grow and reattach qualification remains open and requires an LVM-backed lab. The earlier 7.4.0 failure stays on record.
4. **Volumes already grown with a stale image size.** A `SYSTEM`/`SELF` volume expanded before the growth guard existed can have a physical volume larger than its image size. When the existing growth guard admits the provider version and disk evidence, the driver can attempt restoration growth at reattach. The LVM resize driver would compute a zero-size extension. Whether that command succeeds is not established from source. The driver does not repair these volumes.
5. **VM termination with a grown disk attached.** Source shows the image size is carried over on both patches. This is not natively proven.
6. **Replacement attempts spanning a provider upgrade.** Admitted by design as described above, and not exercised natively.
7. **Other patches.** 7.4.1 and any patch after 7.4.2 are denied for Ceph replacement attach until audited.
8. **Stable promotion gates.** The ordered native qualification receipts, the affected LVM growth and reattach evidence, and the repeated hplsvc health observation all remain open.

Native receipts must record the observed provider version. Do not relabel RC1 through RC4 receipts for this candidate.

Capacity restoration checks the pinned Kubernetes Node and volume binding before
and after reading the exact OpenNebula image and disk. Kubernetes and OpenNebula
provide separate observations. A provider change during the final Kubernetes
check, or a change after the final checks and before OpenNebula receives the
write, can still escape detection at admission.

For disk `CreateVolume` replies, the controller verifies datastore placement,
then reads the exact backing image for readiness before checking Kubernetes
topology and request authority. These are separate observations. A concurrent
provider compatibility change between the datastore and image reads can leave
the reply with stale placement.

## Supervised hpldb rollout

After source approval and protected candidate publication, record the candidate's exact source, chart version `0.6.0-rc.1.one.7.4.2`, image pins and runtime digest aliases, and the live `kube-system` UID. Set `chartArchiveSHA256` in the private candidate to the lowercase hex digest of `opennebula-csi-0.6.0-rc.1.one.7.4.2.tgz` from the protected release's `SHA256SUMS`.

While RC3 remains deployed, stage the source separately. Record the verified 40-character `gh-pages` commit in the private candidate as `chartPagesCommit`. Compare the chart archive at that commit with the protected release archive and require the same SHA-256 before staging. Use the Flux v1 GitRepository `flux-system/opennebula-csi-742-rc1-pages` with URL `https://github.com/SparkAIUR/storage-provider-opennebula.git`, branch `gh-pages`, and the exact commit. Keep the checkout plain, with no custom ignore patterns, sparse checkout, included repositories, or submodule recursion. Use the Flux v1 HelmChart `flux-system/opennebula-csi-742-rc1` with that GitRepository as its source, chart path `./charts/candidates/opennebula-csi-0.6.0-rc.1.one.7.4.2.tgz`, `ChartVersion` reconciliation, and default values. Keep both sources reconcilable so they can rebuild the pinned artifact if source-controller restarts. Verify current Ready status, the matching Git and chart-observed source revisions, and the chart artifact digest before activation. [Flux source-controller v1.8.0 GitRepository API](https://github.com/fluxcd/source-controller/blob/v1.8.0/api/v1/gitrepository_types.go)

Plan the local `kube-system/opennebula-csi` HelmRelease with `spec.chartRef` pointing to that HelmChart in `flux-system`. Omit `spec.chart`, remote `kubeConfig` and post-renderers. Keep both target and storage namespaces at `kube-system` and the Helm release name at `opennebula-csi`. If setting `spec.targetNamespace` explicitly, set `spec.releaseName` explicitly as well. Use the chart's workload names, namespace and `OnDelete` DaemonSet. Complete the preactivation gate before applying the HelmRelease separately or changing the CSI workloads.

Use `RemediateOnFailure` for install and upgrade with zero retries, last-failure remediation disabled, and both wait controls enabled. Set `spec.waitStrategy.name` to `legacy` so Helm can finish the preflight and workload waits before supervised OnDelete replacements begin. Keep upgrade cleanup and force disabled, with rollback as the default remediation strategy. Keep `storageClassReconcile.enabled` false. Preserve the four Helm-owned StorageClasses, including default status, provisioner, and storage settings. Preserve the running node DaemonSet's node selector, affinity, and tolerations. The preactivation check compares the plan against current hpldb readback before and after the census. [Flux helm-controller v1.5.1 HelmRelease API](https://github.com/fluxcd/helm-controller/blob/v1.5.1/api/v2/helmrelease_types.go)

Before activation, record the six reviewed audit datastore IDs in the private candidate as `hpldbPreflightDatastores`. Set the same IDs in the planned HelmRelease's `preflight.datastores`. Use inline Helm values. Leave `spec.valuesFrom` on the release and `spec.valuesFiles` on the HelmChart empty or omitted. Omit `spec.upgrade.preserveValues` or set it to `false`. Set both `preflight.enabled` and `preflight.failReleaseOnError` to `true` and keep Helm install and upgrade hooks enabled. Set `image.digest` to the reviewed CSI driver digest. The preflight Job can inherit the controller image or use a mirror pinned to that digest.

Set the candidate repository and digest explicitly for the shared driver image and for the provisioner, attacher, resizer, registrar, and liveness sidecars. Set `snapshotter.enabled: false` explicitly for hpldb, which lacks the snapshot CRDs.

Set `driver.cephBridgeIdentities` to the privately reviewed policy for the audited datastores with explicit Ceph RBD bridge bindings. Record the SHA-256 of that policy object in `hpldbBridgePolicySHA256` in the private candidate. Compute it from UTF-8 JSON with recursively sorted object keys, preserved array order, compact separators, and ASCII escaping for non-ASCII characters. Keep the binding details and preflight output in the private operator evidence.

Render the exact candidate chart with the planned inline values. Verify that the blocking pre-install and pre-upgrade Job uses the reviewed image digest and covers the full audit list. For each explicitly bound datastore, use the candidate's read-only preflight to check the [fingerprint and reviewed-binding feasibility result](ceph-bridge-identities.md#every-selectable-endpoint-must-be-verified). Freeze the inputs through activation, retain the rendered hook, and check its result before node replacement.

Set `featureGates.topologyAccessibility: true`, `node.requireTopology: true`, `inventoryController.enabled: true`, and `inventoryController.namespace: kube-system` in the hpldb RC1 HelmRelease. The chart supplies one literal inventory namespace to the CSI controller, inventory Deployment, and node driver. Leave that variable out of shared and workload-specific environment overrides. Keep the chart-generated `NODE_ID` from the Pod's `spec.nodeName` and its `--nodeid=$(NODE_ID)` argument. Leave that variable and argument out of extra environment and argument entries. Set `ONE_CSI_CEPHFS_STRICT_NODE_BINDING` in `node.extraEnv` with the literal string `"true"`. Keep the node driver on the in-cluster Kubernetes API route in both `driver.env` and `node.extraEnv`. Preactivation verifies the planned settings. The replacement node driver waits for a valid live system datastore label before it registers. The supervisor and final readback verify the workloads' effective settings and the live Node labels.

Set `driver.lastNodePreference.webhook.enabled: false` in the hpldb RC1 HelmRelease before activation. This hpldb-only setting removes the last-node preference admission endpoint and keeps topology registration and CSI attachment checks active. The supervisor and final readback require the explicit Helm value.

This hpldb rollout requires one CSI controller replica. Freeze the planned RC1 HelmRelease value `controller.replicaCount: 1` before the RC3 preactivation check. Preactivation verifies the same Ready StatefulSet-owned controller Pod before and after the fio census. Node deletion, replacement acceptance, and final readback each require an observed single Ready Pod at the current controller StatefulSet revision. The live StatefulSet counters and Pod ownership must agree with the configured replica count.

The CSI clone and expand lock lives in a single controller process. Multi-replica operation is outside the approved RC1 rollout. The lock does not cover out-of-band provider writes or an interrupted operation whose outcome is still unresolved.

1. Pause new inventory validation submissions. Under the approved hpldb operator procedure, hold the RC3 `opennebula-csi-inventory` Deployment at zero replicas. Keep its reconciliation sources from restoring the old controller. The RC3 manual validation toggle alone leaves benchmark reconciliation active. Confirm the Deployment has observed the hold and the old inventory Pods have stopped.
2. Census the cluster-scoped benchmark Runs and the RC3 manual validation and benchmark Jobs and Pods across namespaces, including ownerless manual Jobs and claims, labeled benchmark resources, retries, and Pods on already-staged volumes. Preserve the Run census in the private evidence. Stop on an `auto` Run unless it is terminating or has a terminal `Succeeded` or `Failed` status for its current generation. A surviving legacy parent can create a second child after RC1 starts, even before either child has a Job or claim. Preserve both Run objects and resolve the handoff under separate authority. At RC3 source commit `aa892db`, the Job and claim prefixes differ and share an identical name suffix. Benchmark resources carry the run label, and Pods are attributed using their exact Job owner UID and claim. Verify the exact claim, bound PV, Job UID, and Pod owner. For possible RC3 manual validation, a Job that can run or resume blocks activation unless the census proves it uses an exact bound native disk. For benchmark CephFS and any unresolved benchmark backing, require terminal Jobs or observed suspended Jobs with no live, pending, or terminating Pods. Verify separately that no fio process or usable existing validation mount can continue to write. Keep suspensions and the submission freeze in force through rollout. Retain resources with uncertain attribution and stop before activation.
3. Record the evidence under `rc3InventoryFio` in the private receipt. Set `startsPrevented`, `retryHoldsFrozen`, `mountsAndProcessesClear`, and `reclaimInputsFrozen` to `true` only after verification, and use `evidenceSHA256` for the digest of the retained census and mount/process evidence. Bind the receipt to hpldb's cluster UID, the candidate SHA-256, and the current `verifiedAt` timestamp. Run the read-only check while RC3 remains deployed: `python3 hack/supervise_rollout.py --context hpldb --check-inventory-fio --candidate candidate.json --drain drain.json --planned-release planned-release.json`. Proceed only on `rc3InventoryFioQuiescent: true`. Pass the exact planned HelmRelease as JSON. The checker verifies the planned release identity, exact chart pin, controller count, topology, webhook, and mandatory preflight settings before reading the cluster. It then verifies Kubernetes 1.36, three Ready Nodes with healthy OnDelete node Pods, and the live `0.6.0-rc.3` chart and observes the controller hold on both sides of the benchmark Run and cross-namespace Job, Pod, PV and PVC census. After the census, the checker repeats the readiness checks and confirms that the DaemonSet UID and generation and each Node and CSI Pod UID match the initial read. It verifies the staged Flux HelmChart and GitRepository before and after the census and checks receipt freshness before issuing its verdict. Possible RC3 manual CephFS validation backing blocks hpldb activation, even when an ownerless claim and a Retain PV have a healthy reciprocal binding. Missing or conflicting evidence about a possible manual claim or its backing also blocks activation. Preserve the PV and claim for separate custody resolution. For possible RC3 benchmark CephFS backing, require an exact reciprocal binding between a Bound PVC and a Bound PV. Both must be nonterminating and the PV itself must have Retain policy. Freeze reclaim policy, the affected validation resources, and any applicable StorageClass inputs through the chart transition and node checks. Pending validation claims and PVs already in release or reclaim block activation when CephFS custody is unresolved. StorageClass policy cannot establish custody of an unbound claim. Preserve storage and resolve custody under separate authority. Keep the old inventory controller stopped until the approved RC1 inventory template takes over.
4. After the approved chart transition, record the owned ControllerRevision hash from live readback. The supervisor verifies the owned template before deletion, the exact candidate Pod on replacement, and the node ServiceAccount’s existing authority to get and list PVs, get PVCs across namespaces, and get the exact Node selected for replacement. The operator running the checks needs permission to impersonate that account and its Kubernetes groups for authorization reviews. The final readback repeats the authorization checks for every admitted Node, binds them to the DaemonSet generation and revision, and checks all three Nodes in one live NodeList. The node template must allow Kubernetes ServiceAccount token automount and use the in-cluster API settings. The gate rejects nonempty or dynamically sourced `HTTPS_PROXY` and `https_proxy` values in the node driver because it cannot verify direct routing to the Kubernetes API. Replacement and final readback verify the read-only Kubernetes credential projection in the driver container, including the default-audience token, cluster CA, and Pod namespace. These checks use Pod and ServiceAccount metadata and never read token contents. Rebind the refreshed inventory fio evidence to the completed candidate and each node's fresh drain receipt. Before both the deletion decision and replacement verdict, the supervisor rechecks the staged chart source, benchmark Runs, inventory Job and Pod quiescence, and PV and PVC reclaim custody. Use the [one-node drain and approval procedure](opennebula-74-upgrade.md) for each of the three nodes. The operator owns cordoning, consumer shutdown, mount and process inspection, VM attachment verification, and cleanup.

Record each named FUSE consumer's exact Deployment or StatefulSet in its drain receipt entry under `controller`, with `kind`, `name`, and `uid`. Use a selector label from that controller and its Pod template. Hold the controller at zero replicas and keep its reconciliation sources frozen until replacement verification finishes. The supervisor rechecks the hold and rollout authority before the final readiness checks for deletion or replacement. The Pod deletion precondition applies only to that Pod, so the operator must keep the separate workload hold in force. Changed, unsupported, or missing hold evidence stops the rollout. An inspected node with zero FUSE consumers uses an empty `consumerPods` list.

Set `rolloutInputsFrozen: true` on the hpldb drain receipt only after establishing an operator freeze on every candidate-affecting input, including the GitOps configuration, Flux chart and source, image pins, controller and inventory templates, and the OnDelete DaemonSet and its revision. The receipt already binds this confirmation to the exact candidate hash, cluster, node and approved Pod UID. Keep the freeze and FUSE holds in force through replacement verification, including when there are no named consumers. The supervisor rechecks rollout authority after the final hold read and stops on observed drift. The operator freeze is cooperative. The Pod deletion precondition cannot fence changes to another resource.

Run `python3 hack/supervise_rollout.py --context hpldb --node NODE --candidate candidate.json --drain drain.json`. Review the dry-run action. Add `--execute` only with current drain evidence and explicit approval for that exact Pod UID. The supervisor requires the exact RC1 chart pin and agreement between Flux’s current attempted config digest and the latest deployed Helm revision on hpldb. An active Flux progressing condition can accompany the independently verified OnDelete wait. A failed or stalled attempt stops the rollout. It rechecks the named consumers after reading the rollout state and issues one graceful delete with Pod UID and resource version preconditions. Before deletion and replacement acceptance, it checks all admitted Nodes in one Kubernetes NodeList and then reads the final combined CSI Pod census. The NodeList, Pod census, and rollout authority are separate observations. The supervisor checks the replacement Pod's identity across these reads and verifies its pinned runtime digests. Verify CSI registration, mount ownership, preserved attachments, and disposable read/write before restoring named consumers or advancing to another node.

The supervisor writes the identity-bound `OpenNebulaFuseDeletion/v1` record to stderr immediately after Kubernetes acknowledges the delete. Retain that record even if replacement verification is interrupted. The original drain evidence must still be within five minutes at both the delete and replacement decisions. If it expires after the delete, the supervisor exits without accepting the replacement and reports the observed node Pod state on stderr. Keep the rollout freeze and consumer holds in force, preserve the receipt and observed state, and stop for separate operator review. The supervisor has no continuation command for this case. Do not issue another delete or advance to another node on this evidence.

Collect private readback with `python3 hack/upgrade_evidence.py collect --context hpldb --candidate candidate.json > readback.json`. The private readback includes the HelmChart and GitRepository evidence for offline verification of the approved archive. Complete the registration, read/write and quarantine attestations from captured evidence, then run `python3 hack/upgrade_evidence.py check --candidate candidate.json --evidence readback.json`. Keep the candidate, drain receipt, action output and readback with the operator. This rollout provides operational candidate evidence. For a separate native qualification receipt, use read-only collection with `collect --native` and the applicable qualification context. Stable qualification still requires hpldb, hplsvc and Bravo in order, and affected LVM growth and reattach still require native LVM evidence.

## Supervised hplsvc and Bravo rollouts

After the preceding cluster's native window passes, record a private `rolloutProfiles[cluster]` entry. Use the exact live `clusterUID`, selected `nodes`, `previousChartVersion`, reviewed `preflightDatastores`, `bridgePolicySHA256`, canonical reviewed HelmRelease `helmSpecSHA256` and raw-byte `preactivationSHA256`. Use RC4 as the hplsvc baseline and 0.5.29 as the Bravo baseline. Both profiles use one controller replica and the same digest-pinned Flux chart source and preflight safeguards as hpldb.

Keep the preactivation receipt private. Record its `cluster`, `clusterUID`, `helmSpecSHA256` and `sourceCommit`. Back its `controlPlaneHealthy`, `legacyStorageCustodyVerified` and `previousWindowPassed` approvals with retained evidence. Restore Bravo to a verified Ready baseline before staging activation. Verify hplsvc's etcd health and lease stability before its rollout.

Run the supervisor with `--check-target-profile --planned-release planned-release.json --preactivation-evidence approved-preactivation.json` and the target context, candidate, and fresh drain receipt. The legacy inventory controller must be held during the check. Use `inventoryFio` in the target drain receipt with the same required checks as `rc3InventoryFio`. Hold any unverified reclaim. Preserve existing StorageClasses and continue the approved OnDelete, one-node-at-a-time procedure. Pass the same preactivation receipt and exact target profile for each node, with fresh Pod UID-bound drain evidence. After the rollout, use `collect --native` to capture the closing readback with timestamps and pinned Flux chart evidence.

## Inventory status writes

The hplsvc RC4 observation recorded restarts of the attacher, provisioner, resizer and inventory controller. A recurrence on November 23 was traced to etcd request timeouts and lost leases during control-plane I/O stalls. The evidence does not show that CSI API writes caused those stalls, and this candidate changes no lease or infrastructure setting. The correction below removes unnecessary writes. It does not resolve the measured etcd stalls, which remain a control-plane issue.

Reviewing the inventory controller for unnecessary writes found one reproducible defect. Every resync rebuilt each status condition with the current time as `lastTransitionTime`. The status therefore always differed, and the controller wrote every datastore and every node on each resync whether or not anything had changed. The default resync intervals are 60 seconds for datastores and 30 seconds for nodes.

The datastore and node observation syncs keep a condition's existing `lastTransitionTime` when its status is unchanged and the timestamp is set. They skip the observation status write when the resulting status is unchanged. A changed observation is still written, and a real transition still gets a new time.

Recurring writes remain in these paths.

- A successful VM lookup refreshes the node's hotplug diagnosis. Changes to its observation time or age still cause a status write.
- The sync reads the hotplug observation ConfigMap once at the start. For each successful VM lookup, it reads the ConfigMap again and attempts to persist the refreshed observation.
- The last validation age display can change on resync for both discovered and missing datastores, even when provider data is unchanged. It uses the last completion time or, if none is recorded, the last run time.
- Benchmark reconciliation still sends a status patch for a steady running Job, even when its status is unchanged.

An unchanged running manual validation, rejected auto benchmark, or benchmark waiting for datastore verification skips the status write. A request with a missing datastore can record a terminal failure or wait for backing verification.

New manual and benchmark fio Jobs start suspended. The inventory controller records the acknowledged Job UID on the exact claim, then rechecks the held Job, request, claim, PV, and native disk before authorizing the Job with a resource-version-guarded update. A restart can resume a held Job with its exact claim receipt. If Job creation succeeded but its UID was never recorded on the claim, the controller leaves that Job suspended for operator review. Kubernetes provides a write precondition on the Job alone. A request, PVC, PV, or provider change after its final observation and before the Job update can escape detection. Closing that interval would require a separately approved change to the admission or cancellation contract.

If a Job disappears after the controller records its start in request status, the controller holds that generation or nonce for review, even if the claim is gone. If both objects disappear after the Job is authorized but before the start is recorded, no remaining record proves it started. Preventing replay in that interval requires a separately approved durable authorization record.

Reducing the node diagnosis or observation writes changes what operators see in those fields and needs its own reviewed change with write-count tests.

## Validation

### Recorded local results

The candidate results below are from commit `8a2166fccbe388e0f77681fc5084a47f35102697`, tested on 2026-11-23 with Go 1.27.4 and Helm 3.21.4. The unchanged RC4 export at `600b8621818fec0c0f812a7e006ac70c86db7858` ran first and passed the same Go suites.

| Check | Command | Result |
|---|---|---|
| Format and build | `gofmt -l cmd pkg`, `go build ./...` | No files listed; build passed |
| Vet | `go vet ./...` | Passed |
| Full Go suite | `go test -count=1 ./...` | All seven test packages passed |
| Race suite | `go test -race -count=1 -timeout 45m ./pkg/csi/driver ./pkg/csi/opennebula ./pkg/inventory/...` | All five packages passed |
| CSI sanity | `RUN_CSI_SANITY_TESTS=1 go test ./pkg/csi/driver -run '^TestFixtureCSISanity$' -count=1 -v` | Exit 0. The test skips itself when this variable is set, as on RC4; the same fixture subset passes inside the full suite |
| Evidence tooling | `uv run --no-project --with PyYAML==6.0.3 python -m unittest discover -s hack -p 'test_*.py'` | 17 tests passed |
| Chart alignment | `bash hack/validate-chart-version-alignment.sh v0.6.0-rc.1.one.7.4.2` | Passed; the RC4 tag is rejected |
| Chart lint and render | `helm lint helm/opennebula-csi`, `helm template` with each of the five example values files | Passed; each render differs from RC4 only in the driver image tag and the generated webhook certificate |
| StorageClass reconcile render | `bash hack/validate-storageclass-reconcile-render.sh` | Passed |
| Lint | `make lint` (golangci-lint 2.15.0) | 61 findings at the recorded commit, identical to RC4 |

From 14:21 local time, unrelated processes held 18 of the validation machine's 20 cores. On the recorded candidate commit, the driver package took 500 seconds in the full run and 1,292 seconds in the race run. Before that load began, an earlier candidate full run took 253 seconds, and the RC4 full and race runs took 196 and 443 seconds. The 7.4.2 rerun at the recorded candidate commit added about 12 seconds without the race detector. A race run at Go's default 10-minute package timeout on an unloaded machine is still due.

Under that load, `TestControllerPublishCapacityRestorationRetries` and `TestControllerManualUnpublishPreservesUnobservedProvenance` each failed once in the first full-suite attempt. In 30 repeats under the same load, the tests failed 3 and 2 times on RC4 and 4 and 0 times on the recorded candidate commit, respectively. Both passed in the full and race runs in the table.

The following comparisons were recorded for that candidate source and the RC4 behavior.

- The recorded commit ran `TestReplacementAttachAdmittedVersions` against the pure allowlist helper and `TestReplacementAttachVersionGate` against three XML-RPC entry points. Restoring the RC4 gate made the 7.4.2 helper case and the three 7.4.2 entry-point cases fail.
- The five scenarios exercised by the original `TestCephReplacementPathsOnOpenNebula742` each had failures with the RC4 gate restored.
- `TestDatastoreSyncWritesStatusOnlyWhenObservationChanges` and `TestNodeSyncPreservesConditionTransitionsAndSkipsUnchangedStatus` count status writes through the real sync. On RC4, three unchanged resyncs of two datastores send six status writes.
- `TestProviderGrowthCompatibility742AdmitsAffectedTargets` and `TestProviderGrowthCompatibility742KeepsIdentityAndVersionDenials` also passed on RC4. They cover the existing growth rule and its evidence checks on 7.4.2.

### Test expectations for the final candidate

The fixtures revised after the recorded candidate commit still need validation on the final head.

- `TestReplacementAttachVersionGate` covers the shared version matrix through settled attachment absence, destination disk absence and retired source verification. An unlisted reply or failed lookup must stop each path after one version read.
- `TestReplacementAttachAdmittedVersionStillRequiresProof` expects a settled Ceph disk to prove the pending attempt when its marker matches the attempt ID. Missing and mismatched markers must be denied on both admitted patches. The XML-RPC fixture rejects any provider mutation. Restoring the RC4 gate would still let the 7.4.0 cases reach the marker check and would deny the matching-marker case on 7.4.2 at the version gate.
- `TestCephReplacementPathsOnOpenNebula742` runs the five driver scenarios with cases selected for version-gated replacement. The static PV scenario runs rebind followed by Node replacement in both queue modes. The recreated-Node scenario omits the fresh VolumeAttachment refusal and the provider version lookup fault. The retry subset exercises the admitted reply. The full standalone matrices keep their 7.4.0 coverage, including the four denied replies in both retry queue modes.
- `TestProviderGrowthCompatibility742AdmitsAffectedTargets` covers explicit expansion and restoration on 7.4.2 for `SYSTEM`, `SELF`, and `NONE`. Both operations must see `RESIZE` and `SIZE_PREV` clear, record the verified capacity, and read it back from the image. `TestProviderGrowthCompatibility742KeepsIdentityDenials` covers persistent-disk identity refusals. `TestProviderGrowthCompatibilityVersions` covers malformed replies, and `TestProviderGrowthCompatibilityFreshVersionAndFailures` covers lookup faults.
- `TestNodeSyncPreservesConditionTransitionsAndSkipsUnchangedStatus` expects no status write for an unchanged missing node. For a node with a successful VM lookup, it checks that the status and ConfigMap record a new observation time and keep the first observation and last change times. It also checks that only conditions whose status changes get a new transition time.

Local fixtures are not native receipts and must not be submitted as such.
