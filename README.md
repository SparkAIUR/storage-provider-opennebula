# SparkAI OpenNebula CSI

`storage-provider-opennebula` is the SparkAI fork of the OpenNebula CSI driver for Kubernetes. The active compatibility target on branch `v7.4.2` is **OpenNebula `7.4.2`** (including numeric package-revision variants such as `7.4.2-1`) over XML-RPC; compatibility maintenance branches follow the `v<opennebula-host-version>` naming pattern going forward. Only controller, inventory-controller, and preflight modes require `ONE_XMLRPC` and `ONE_AUTH` — node DaemonSet pods omit `ONE_AUTH` and `ONE_XMLRPC` and run without `ControllerServer`. See [release artifacts](#release-artifacts) for distribution and exact-patch compatibility records, the [upgrade runbook](docs/opennebula-74-upgrade.md) for qualification and rollout gates, and the [7.4.2 candidate notes](docs/opennebula-742-candidate.md) for runtime behavior by provider patch.

This fork is focused on Omni deployments on OpenNebula and removes the old requirement that a datastore literally named `default` must exist for PVC provisioning.

## Current scope

- Provision PVCs on explicitly configured OpenNebula datastores.
- Support global driver datastore defaults and per-StorageClass overrides.
- Support `least-used`, `ordered`, and `autopilot` datastore selection policies.
- Support `Filesystem` and `Block` volume modes.
- Support `ReadWriteOnce`, `ReadOnlyMany`, and CephFS-backed filesystem volumes for `ReadWriteOnce`, `ReadOnlyMany`, and `ReadWriteMany`.
- Support CSI volume expansion for attached disks and dynamic CephFS subvolumes. See [volume expansion](#volume-expansion) for restrictions.
- Support `NodeGetVolumeStats`, driver-native Prometheus metrics, Kubernetes Events, and PV placement annotations.
- Support preflight validation through the binary and an optional Helm Job.
- Support disk-backed PVC-to-PVC clones and existing snapshot management. See [snapshots and clones](#snapshots-and-clones) for restrictions.
- Support gated topology accessibility plus CephFS snapshot/clone and self-healing flows.
- Support `local`, OpenNebula Ceph RBD, and SparkAI CephFS datastores.
- Keep the internal selection/provider structure ready for future `nfs` support.

The [rc.7 candidate](docs/opennebula-742-candidate.md#rc7-stability-changes) targets safer CephFS delete, resize and recovery, controller failover and more consistent Sentry grouping. Spark CI runs six driver race-test shards. Native qualification for this candidate remains open.

## Validated Staging Matrix

The staging lab validated the following matrix on earlier releases. Legacy `v0.6.0-rc.4` targets OpenNebula `7.4.0`; active branch `v7.4.2` (`v0.6.0-rc.5.one.7.4.2` / `v0.6.0-rc.6.one.7.4.2`) targets OpenNebula `7.4.2` (including `7.4.2-1` numeric package revisions), with native qualification tracked in the [OpenNebula 7.4.2 candidate notes](docs/opennebula-742-candidate.md#unresolved-paths).

- local RWO volumes on an OpenNebula image datastore
- Ceph RBD RWO volumes on a Ceph-backed image datastore with a Ceph system datastore
- CephFS static and dynamic RWX volumes on a SparkAI CephFS `FILE` datastore
- ROX clones on the disk-backed path

Historical staging coverage:

- Local RWO create, mount, resize, detach, reattach, and delete cleanup
- Ceph RBD RWO create, mount, resize, detach, reattach, and delete cleanup
- CephFS static RWX create, publish across nodes, and retain-on-delete behavior
- CephFS dynamic RWX create, publish across nodes, resize, snapshot create/delete, clone, snapshot restore, and delete cleanup
- Disk-path CSI snapshots and PVC clones, subject to the [current restrictions](#snapshots-and-clones)
- `NodeGetVolumeStats`, driver metrics, PV placement annotations, and Kubernetes Events
- `detachedDiskExpansion`, subject to the [current restrictions](#volume-expansion)
- `cephfsExpansion`

See the [feature-gate reference](helm/opennebula-csi/README.md#feature-gates) for optional features and their defaults.

## Release artifacts

- Container images:
  `ghcr.io/sparkaiur/opennebula-csi:<tag>`
  `docker.io/nudevco/opennebula-csi:<tag>`
- Release versions and changes: [CHANGELOG.md](CHANGELOG.md).
- Exact OpenNebula patch claims and release records: [release compatibility policy](docs/release-compatibility.md).
- `virtio-scsi` VM configuration and migration notes: [virtio-scsi VM preparation and migration guide](docs/virtio-scsi-vm-preparation.md).
- Validation and rollout evidence: [node expansion](docs/node-expansion.md) and [CephFS recovery](docs/cephfs-recovery.md).
- Historical Helm repo: `https://sparkaiur.github.io/storage-provider-opennebula/charts/`. For current publication channels, see the [upgrade runbook](docs/opennebula-74-upgrade.md).
- Chart name: `opennebula-csi`
- Source repo: `https://github.com/SparkAIUR/storage-provider-opennebula`

## Datastore selection

The driver now resolves its provisioning datastores from two layers:

1. StorageClass parameters
2. Driver defaults from environment or Helm values

If both are present, the StorageClass wins.

### Supported control parameters

These parameters are reserved by the CSI driver:

- `datastoreIDs`: CSV list of datastore identifiers, for example `100`, `100,101,102`, or `default`
- `datastoreSelectionPolicy`: `least-used`, `ordered`, or `autopilot`
- `fsType`: filesystem hint for filesystem volumes

All other StorageClass parameters are passed through to the existing disk/image handling logic. That allows tuning values such as `devPrefix`, `cache`, `driver`, and similar OpenNebula disk options.

### Driver environment variables

- `ONE_CSI_DEFAULT_DATASTORES`: global CSV datastore list, for example `100,101`
- `ONE_CSI_DATASTORE_SELECTION_POLICY`: `least-used`, `ordered`, or `autopilot`
- `ONE_CSI_ALLOWED_DATASTORE_TYPES`: CSV list, default `local,ceph,cephfs`
- `ONE_CSI_FEATURE_GATES`: CSV feature-gate map for alpha features
- `ONE_CSI_METRICS_ENDPOINT`: driver-native metrics endpoint, default `:9810`
- `ONE_CSI_VM_HOTPLUG_TIMEOUT_SECONDS`: legacy alias for the base VM hotplug timeout, default `120`
- `ONE_CSI_VM_HOTPLUG_TIMEOUT_BASE_SECONDS`: base VM hotplug timeout, default `120`
- `ONE_CSI_VM_HOTPLUG_TIMEOUT_PER_100GI_SECONDS`: additional timeout per 100 GiB bucket, default `60`
- `ONE_CSI_VM_HOTPLUG_TIMEOUT_MAX_SECONDS`: maximum VM hotplug timeout, default `900`
- `ONE_CSI_HOTPLUG_ACTIVE_TRANSFER_MAX_TIMEOUT_SECONDS`: upper ceiling for active typed hotplug transfers (`HOTPLUG*` / transfer states), default `3600` (bounded by the queue active limit default `900s` and CSI sidecar RPC timeout `960s`)
- `ONE_CSI_VM_HOTPLUG_STUCK_VM_COOLDOWN_SECONDS`: cooldown after a VM stays stuck in hotplug through the full timeout, default `300`
- `ONE_CSI_LOCAL_RESTART_OPTIMIZATION_ENABLED`: enable best-effort same-node restart reuse for opted-in local PVCs, default `true`
- `ONE_CSI_LOCAL_RESTART_DETACH_GRACE_SECONDS`: default delayed-detach grace for opted-in local PVCs, default `90`
- `ONE_CSI_LOCAL_RESTART_DETACH_GRACE_MAX_SECONDS`: maximum delayed-detach grace allowed by per-PVC override, default `300`
- `ONE_CSI_DEFAULT_DEV_PREFIX`, `ONE_CSI_Q35_SCSI_GUARD_MODE`, `ONE_CSI_VIRTIO_SCSI_MIGRATION_OVERRIDE`: controller-only disk bus defaults, `q35` `OS/SD_DISK_BUS="scsi"` guard (`warn`, `strict`, `off`), and opt-in `vd` -> `sd` attach migration override (see [virtio-scsi VM preparation](docs/virtio-scsi-vm-preparation.md)).
- `ONE_CSI_LOCAL_RESTART_REQUIRE_NODE_READY`: require Kubernetes node and OpenNebula VM readiness before using delayed detach, default `true`
- `ONE_CSI_FEATURE_GATES=...localRWOAutoProtection=false...`: optional protect-only inferred maintenance gate for local `RWO` volumes. When enabled, a last-good node that is `NotReady`, `unschedulable`, or actively draining blocks cross-node publish and forces required affinity, but it does not publish maintenance-ready keys or create/release maintenance holds.

### Policy behavior

- `least-used`: sort eligible datastores by free capacity descending, then try them in that order
- `ordered`: use the configured order as-is
- `autopilot`: score eligible datastores by free-space ratio, absolute free space, recent provisioning failures, and current in-flight selections

If a candidate datastore does not have enough free capacity, the driver falls through to the next eligible datastore. If no configured datastore can satisfy the request, provisioning fails with a capacity error.
When the driver falls back to a later datastore, it emits `DatastoreFallback` events and records the chosen placement on the resulting PV annotations.

## Datastore category support

Provisioning targets must be OpenNebula datastore categories that can accept image allocation.

Current rules:

- `IMAGE`: supported for PVC provisioning
- `FILE`: supported for SparkAI CephFS filesystem datastores when the datastore template exposes the required CephFS attributes
- `SYSTEM`: rejected for `CreateVolume`

For OpenNebula local-style datastores, the driver treats `local`, `fs`, `fs_lvm`, and `fs_lvm_ssh` as local-compatible backends.

### Local datastore placement guidance

OpenNebula local-style image datastores are best treated as placement-sensitive, not portable.

Recommended operator pattern for local-backed StorageClasses:

- use `volumeBindingMode: WaitForFirstConsumer`
- keep `compatibilityAwareSelection=true`
- satisfy the [topology labeling requirements](#topology-accessibility) before using local-backed provisioning
- use local-backed classes for node-sticky RWO workloads, not for workloads that must move freely between nodes

Important limitation:

- the driver does not perform CSI-side host-to-host data migration for local-backed PVCs
- cross-node movement is subject to the [local RWO protection rules](#restart-optimization-for-local-statefulsets), and the underlying storage must already be attachable by OpenNebula from the configured image datastore path
- if OpenNebula cannot resolve the source image path during attach, the fix is in datastore layout or transfer-manager configuration, not in CSI-side file sync
- the controller serializes attach/detach/expand operations per volume and allows only one active VM hotplug per node; with the default hotplug queue enabled, later requests wait within a bounded queue budget
- hotplug attach and detach use a size-aware timeout budget derived from the actual OpenNebula disk size
- node-side device discovery now uses a smaller dedicated timeout budget so healthy fast-path mounts fail and retry quickly instead of waiting through the full hotplug recovery budget
- if a VM stays non-ready through the full hotplug timeout, the controller places that VM into a temporary recovery cooldown and rejects new hotplug work with retryable `Unavailable`
- recreating local-backed StatefulSet workloads should still be treated as node-sticky; if the workload must move freely across nodes after recreation, use Ceph RBD or CephFS instead

### Restart optimization for local StatefulSets

The driver now supports an opt-in delayed-detach path for local-backed `ReadWriteOnce` PVCs. This is aimed at StatefulSet restarts where the replacement pod often lands back on the same node.

Behavior:

- `ControllerUnpublishVolume` does not detach immediately for opted-in local PVCs
- the disk stays attached for a short grace period, default `90s`
- if the replacement pod is published back to the same node during that window, the controller reuses the existing attachment and skips detach/reattach
- if the replacement pod lands on a different node while sticky reuse, maintenance mode, local-device recovery, or last-known-good history still protects the volume, the controller rejects the cross-node publish with retryable `Unavailable`
- if Kubernetes asks to detach while an active pod or non-deleting `VolumeAttachment` still desires the same node, the controller treats that stale same-node detach as successful and leaves the disk attached
- if stale sticky state points at an old node where OpenNebula already reports the disk absent, the controller clears the sticky state instead of issuing another detach

This path is now a hard same-node safety gate until the driver proves release safety or an operator sets `storage-provider.opennebula.sparkaiur.io/allow-cross-node-until=<RFC3339>` on the PV. Active protection returns retryable `Unavailable`; repair-required states such as missing image records, metadata drift, or wrong-device identity return `FailedPrecondition`.

Opt in from a StatefulSet `volumeClaimTemplates` entry:

```yaml
volumeClaimTemplates:
  - metadata:
      name: data
      annotations:
        storage-provider.opennebula.sparkaiur.io/restart-optimization: "sticky-local-restart-v1"
        storage-provider.opennebula.sparkaiur.io/detach-grace-seconds: "90"
    spec:
      accessModes:
        - ReadWriteOnce
      storageClassName: opennebula-local-rwo
      resources:
        requests:
          storage: 8Gi
```

Recommended workload-side guidance:

- use a local `RWO` StorageClass with `volumeBindingMode: WaitForFirstConsumer`
- prefer ordinary StatefulSet rollout/restart flows over delete-and-recreate workflows
- keep replica placement predictable with anti-affinity or topology spread when appropriate
- do not use this as a substitute for portable storage; use Ceph RBD or CephFS if the workload must move freely across nodes

### Additional CSI fast-path behavior

The local restart path includes a broader CSI performance and stability layer:

- the node plugin prefers `/dev/disk/by-id` resolution and caches device paths subject to the [device identity contract](docs/v0.5.29-review-followup.md#implemented-corrections)
- same-node hotplug work is queued fairly instead of failing fast with `node_busy`
- local-device self-heal requires recorded provider completion followed by device verification through `NodeStageVolume` or raw-block `NodePublishVolume`; new and already-bound block publishes reject unfinished or changed recovery authority before exposing the device or returning success
- when metadata still says the disk is attached but the guest runtime cannot see it, automatic recovery stops with a manual-repair outcome; consumers must be drained before external attachment repair because this release has no node/controller no-mount handoff
- the controller can inject a soft last-node scheduling preference for local single-writer pods so StatefulSet restarts are more likely to land back on the previous node
- a conservative stuck-attachment reconciler repairs orphaned OpenNebula attachments and stale `VolumeAttachment` objects
- OpenNebulaNode `HotplugStuck` inventory status immediately pauses new hotplug work for that node until readiness gates and inventory diagnosis clear
- hotplug queue snapshots use independent per-node workers, two-second API deadlines, and up to five delayed retries; completion clears bypass debounce and superseded snapshots cannot overwrite them
- attach, detach, and device-resolution latencies now feed an adaptive timeout window so slower environments raise budgets without reducing the current static timeout floor

### Controller maintenance mode

For Talos/Kubernetes rolling maintenance on clusters with local RWO volumes, operators can pause cross-node PVC movement through the controller ConfigMap:

```bash
kubectl -n kube-system patch configmap opennebula-csi-hotplug-state \
  --type merge \
  -p '{"data":{"maintainenceMode":"true"}}'
```

The controller accepts both `maintainenceMode` and `maintenanceMode`. While active, it prepares local non-CephFS `ReadWriteOnce` volumes, publishes `maintainenceReady=true`, injects required same-node affinity for eligible pods, holds maintenance detaches without physical OpenNebula detach, and rejects cross-node attach attempts with retryable `Unavailable`.

When maintenance is complete, set the mode key back to `false`. The controller removes `maintainenceReady`/`maintenanceReady` and releases maintenance holds gradually using `driver.maintenanceMode.releaseMinSeconds` and `driver.maintenanceMode.releaseMaxSeconds`.

### OpenNebula metadata drift guard

For local non-CephFS `ReadWriteOnce` volumes, the controller now checks OpenNebula image and VM disk metadata before attempting a cross-node attach. If OpenNebula still reports the image owned by another VM, or a detach fails while OpenNebula still reports an owner, the driver classifies the condition as metadata drift and returns `FailedPrecondition` with the image ID, owner VM IDs, disk IDs, and target devices it could observe.

This guard is intentionally read-only. It does not edit the OpenNebula database or run host-level `virsh` repair. After repeated matching failures, the controller records a temporary volume quarantine in `opennebula-csi-volume-quarantine-state` (filtering stale pre-attempt VM errors and running 5-minute TTL/placeholder GC sweeps with observed CAS cleanup) so retry loops stop issuing new physical hotplug work while operators repair OpenNebula state.

Default controls:

- `ONE_CSI_METADATA_DRIFT_QUARANTINE_ENABLED=true`
- `ONE_CSI_METADATA_DRIFT_QUARANTINE_FAILURE_THRESHOLD=2`
- `ONE_CSI_METADATA_DRIFT_QUARANTINE_TTL_SECONDS=1800`

### Host artifact quarantine

For local `fs_lvm_ssh` attach failures, the controller now preserves stale host-artifact details from OpenNebula instead of returning only `failed to attach volume`. If the failure references a host-local LV such as `lv-one-161-2`, or a local attach failure can be tied to the predicted VM/disk slot, the driver classifies it as `host_local_lv_conflict`, records a read-only quarantine in `opennebula-csi-host-artifact-state`, and returns `FailedPrecondition` with the VM ID, disk ID, target, LV name, and repair hint.

This path is intentionally read-only. Physical LV conflict holds are kept distinct from metadata drift so a `READY`/zero-owners disk census alone does not clear a confirmed host fault; repeated attempts stay blocked until an operator repairs the host artifact externally and clears the matching `opennebula-csi-host-artifact-state` key, or until the quarantine TTL expires.

Default controls:

- `ONE_CSI_HOST_ARTIFACT_QUARANTINE_ENABLED=true`
- `ONE_CSI_HOST_ARTIFACT_QUARANTINE_FAILURE_THRESHOLD=1`
- `ONE_CSI_HOST_ARTIFACT_QUARANTINE_TTL_SECONDS=3600`

New workload controls:

- pod or PVC opt-out annotation:
  `storage-provider.opennebula.sparkaiur.io/last-node-preference: "disabled"`
- PV-only emergency override annotation:
  `storage-provider.opennebula.sparkaiur.io/allow-cross-node-until: "<RFC3339 UTC>"`

### Manual node targeting for local RWO remediation

For local, single-writer, non-shared volumes, operators can now supply an explicit placement target for debugging and repair workflows.

Supported PV or PVC annotations:

- `storage-provider.opennebula.sparkaiur.io/required-node`
- `storage-provider.opennebula.sparkaiur.io/required-node-until`
- `storage-provider.opennebula.sparkaiur.io/preferred-node`
- `storage-provider.opennebula.sparkaiur.io/placement-reason`

Resolution precedence is fixed:

1. PV `required-node`
2. PVC `required-node`
3. controller-inferred protected node
4. PV `preferred-node`
5. PVC `preferred-node`
6. PV `last-attached-node`
7. deprecated PV `preferred-last-node` fallback

Behavior:

- `required-node` is hard. The webhook pins the Kubernetes Node name through required node affinity, and the controller rejects publish attempts to any other node with retryable `Unavailable`.
- invalid or conflicting explicit `required-node` values return `FailedPrecondition`. Validation checks that the Kubernetes node exists, is not tombstoned in OpenNebula inventory, and belongs to a compatible system datastore for the volume.
- `required-node-until` uses RFC3339 UTC. After expiry, the driver ignores the manual requirement, keeps the annotation in place, and surfaces the expired state in warnings, events, and support-bundle output.
- `preferred-node` is soft. It injects preferred hostname affinity even when pod-level `last-node-preference: disabled` opt-out is set, because this is an explicit operator decision rather than an automatic heuristic.
- historical `last-attached-node` is also soft. If the node is missing, tombstoned, or topology-incompatible, the driver downgrades it to warnings and skips the hint instead of blocking admission or maintenance reconciliation.
- `storage-provider.opennebula.sparkaiur.io/allow-cross-node-until` remains the only cross-node override. It can authorize an explicit `required-node` that conflicts with inferred protected ownership, but it does not bypass topology validation, repair-required states, or quarantine.
- For the deprecated `storage-provider.opennebula.sparkaiur.io/preferred-last-node` fallback, see [compatibility guidance](helm/opennebula-csi/DEBUGGING.md#deprecated-annotation).

When `driver.lastNodePreference.webhook.failurePolicy` is left empty (`""`, default), the chart selects `Ignore` when `controller.replicaCount <= 1` and `Fail` when `controller.replicaCount > 1` (explicit `"Fail"` or `"Ignore"` overrides the default). The webhook excludes `kube-system` via `namespaceSelector` as well as driver-owned pods via `matchConditions`, and supports either auto-generated TLS Secrets, `existingSecret`, or `certManager`.

New support signals:

- support bundles now include sticky attachment state, durable `volumeHistory`, active `volumeRepairState`, `lastNodeProtection`, hotplug queue reason summaries, volume quarantine state, host artifact quarantine state, OpenNebula metadata drift details, and adaptive timeout observations/recommendations
- support bundles now also include `volumeDemand`, typed local-device recovery reports, controller pod age/restart diagnostics, node-local disk session diagnostics when readable, and a node-session reference that points operators to `opennebula-csi --mode=local-disk-sessions` when that evidence must be gathered from a node plugin pod
- pending runtime confirmation, timed-out same-node repair episodes, and stale attach/detach suspicion remain visible through `volumeRepairState`, recent queue reasons, local-device reports, and node-local session metadata instead of being cleared on controller-side metadata attach alone
- controller/node metrics expose queue depth, device-resolution methods, last-node preference outcomes, reconciler actions, and adaptive timeout recommendations

Canonical annotation namespace:

- driver-owned PV/PVC annotations use `storage-provider.opennebula.sparkaiur.io/*`
- `storage-provider.opennebula.sparkaiur.io/last-attached-node` is the canonical last-node annotation consumed by the driver
- legacy `csi.opennebula.io/last-attached-node` is ignored and reported in `volume-health`/support-bundle annotation audits

## Access mode support

Current access mode matrix:

- `ReadWriteOnce`: supported on the disk path and on the CephFS shared-filesystem path for `Filesystem` volumes
- `ReadOnlyMany`: supported on the disk path and on the CephFS shared-filesystem path for `Filesystem` volumes
- `ReadWriteMany`: supported for `Filesystem` volumes on the CephFS shared-filesystem path
- `MULTI_NODE_SINGLE_WRITER`: supported for `Filesystem` volumes on the CephFS shared-filesystem path
- `Block` + multi-node write: not supported

Routing is determined by the requested volume capability plus the selected datastore backend:

- `Filesystem` volumes route to the CephFS shared-filesystem path when the StorageClass resolves exclusively to CephFS datastores or explicitly uses `sharedFilesystemPath` / `sharedFilesystemSubvolumeGroup`
- disk-backed and block-backed volumes stay on the OpenNebula disk/image path
- StorageClasses must not mix CephFS and disk/image datastore IDs

### Disk path vs shared-fs path

- Databases and other single-writer application data should still use the OpenNebula `IMAGE` datastore path
- Shared caches, model stores, and other multi-node RWX workloads can use the CephFS shared-filesystem path
- Single-node filesystem workloads can also use CephFS when portable filesystem semantics are preferred over attached-disk semantics
- `ReadOnlyMany` is supported on both the disk path and the CephFS shared-filesystem path
- CephFS expansion is enabled by default
- CephFS snapshots and clones remain implemented behind feature gates and stay alpha-off by default

## Ceph RBD support

This section covers OpenNebula Ceph **RBD** `IMAGE` datastores. For SparkAI CephFS `FILE` datastores, see [CephFS Filesystem Support](#cephfs-filesystem-support).

Current Ceph support matrix:

- Ceph Image Datastore + Ceph System Datastore
- Ceph Image Datastore + SSH System Datastore

The driver validates Ceph datastores before provisioning and also validates the target VM deployment mode before attach.

For Ceph Image Datastores the driver requires:

- `DS_MAD=ceph`
- `TM_MAD=ceph`
- `DISK_TYPE=RBD`
- `POOL_NAME`
- `CEPH_HOST`
- `CEPH_USER`
- `CEPH_SECRET`
- `BRIDGE_LIST`

For supported bridge endpoint syntax and operator-reviewed identity bindings, see the [Ceph bridge identity contract](docs/ceph-bridge-identities.md).

For Ceph System Datastores in Ceph mode the driver requires:

- `TM_MAD=ceph`
- `DISK_TYPE=RBD`
- the same Ceph connection identity as the image datastore:
  `POOL_NAME`, `CEPH_HOST`, `CEPH_USER`, `CEPH_SECRET`
- if defined on both sides, `CEPH_CONF` and `CEPH_KEY` must also match

If the target VM is running on an SSH System Datastore, attach is allowed and the driver logs that OpenNebula SSH mode caveats apply.

### Ceph prerequisites

Operators must prepare the OpenNebula environment before using Ceph-backed StorageClasses:

- Ceph client tools must be installed on the OpenNebula frontend and hypervisor nodes.
- OpenNebula nodes using Ceph must be configured as Ceph clients.
- The libvirt secret referenced by `CEPH_SECRET` must exist on the hypervisor nodes.
- The required Ceph keyring/key material must be present where OpenNebula expects it.
- Ceph Image and System Datastores must be created in OpenNebula with the required attributes above.
- OpenNebula should inherit datastore attributes needed for VM disk deployment, typically:
  `CEPH_HOST`, `CEPH_SECRET`, `CEPH_USER`, `CEPH_CONF`, `POOL_NAME`, `DISK_TYPE`
- If you rely on formatted datablocks, the filesystem requested through `fsType` must be supported by the OpenNebula datastore drivers and `mkfs.<fs>` must be available on the relevant nodes.

Optional Ceph datastore attributes supported by the driver and documentation:

- `CEPH_CONF`
- `CEPH_KEY`
- `RBD_FORMAT`
- `EC_POOL_NAME`
- `CEPH_TRASH`

## CephFS Filesystem Support

CephFS support in this fork is a SparkAI shared-filesystem path. It is separate from the existing OpenNebula image-backed disk path.

CephFS routing requirements:

- volume capability must be `Filesystem`
- the selected datastore set must resolve exclusively as `cephfs`, or the StorageClass must explicitly use `sharedFilesystemPath` / `sharedFilesystemSubvolumeGroup`
- StorageClasses must not mix CephFS and disk/image datastore IDs

Required OpenNebula datastore template attributes for CephFS:

- `SPARKAI_CSI_SHARE_BACKEND=cephfs`
- `SPARKAI_CSI_CEPHFS_FS_NAME`
- `SPARKAI_CSI_CEPHFS_ROOT_PATH`
- `SPARKAI_CSI_CEPHFS_SUBVOLUME_GROUP`
- `CEPH_HOST`

Optional datastore template attributes:

- `CEPH_CONF`
- `SPARKAI_CSI_CEPHFS_MOUNT_OPTIONS`

CephFS StorageClass parameters:

- `sharedFilesystemPath`
  - if set, the claim is treated as a static existing CephFS path
  - if unset, the driver dynamically provisions a CephFS subvolume
- `sharedFilesystemSubvolumeGroup`
  - optional override for the datastore default
- `cephfsMounter`
  - optional, defaults to `fuse`
  - accepts `fuse` or `kernel`
  - `kernel` requires `cephfsKernelMounts=true` plus host kernel CephFS client support

CephFS secret references:

- dynamic provisioning and deletion use the standard CSI provisioner secret reference
- CephFS expansion uses the standard CSI controller-expand secret reference
- node-side mounts use the standard CSI node-stage secret reference

Expected CephFS secret keys:

- provisioner secrets: `adminID`, `adminKey`
- node-stage secrets: `userID`, `userKey`

### CephFS prerequisites

- the selected datastore must be an OpenNebula `FILE` datastore
- the datastore template must expose the SparkAI CephFS attributes above
- Ceph monitor endpoints in `CEPH_HOST` must be reachable from the controller and node plugin pods
- the runtime image now includes `ceph`, `ceph-fuse`, and related Ceph packages
- CephFS node-stage auth is provided through Kubernetes Secret refs, not host-global Ceph config
- static CephFS paths configured through `sharedFilesystemPath` must already exist; the driver does not create them
- dynamic CephFS provisioning requires a Ceph user with permission to create, getpath, and remove subvolumes in the configured filesystem and subvolume group
- dynamic CephFS expansion also requires `csi.storage.k8s.io/controller-expand-secret-name` and `csi.storage.k8s.io/controller-expand-secret-namespace` on the StorageClass, typically pointing at the same secret used for the provisioner path
- CephFS expansion, snapshot, and clone flows require the corresponding feature gates to be enabled before use
- `cephfsPersistentRecovery=true` is enabled by default and persists node-local CephFS session state for startup and periodic recovery scans
- the default CephFS node mount path remains `ceph-fuse`; `cephfsMounter=kernel` is opt-in
- when `mount.ceph` is present, kernel mounts use `secretfile=`; otherwise, the direct kernel fallback executes the internal non-argv `internal-cephfs-mount` helper (reading the `0600` secret file descriptor without putting keys in `argv`)
- on Omni/Talos, `cephfsMounter=kernel` requires CephFS kernel client support in the node image or system extensions on every worker that may mount the volume, and setting `cephfsKernelMounts=true` enables `hostNetwork: true` and `ClusterFirstWithHostNet` on node DaemonSet pods (`node.healthzPort` defaults to `9808`; audit node firewall rules for host-network listeners on `:9808`, `:9810`, and `:8688`)

### CephFS alpha feature gates

- `cephfsSnapshots=true` enables `CreateSnapshot`, `DeleteSnapshot`, and snapshot listing for dynamic CephFS subvolumes
- `cephfsClones=true` enables PVC clone from CephFS volumes and restore from CephFS snapshots
- `cephfsSelfHealing=true` enables one lazy-unmount/remount recovery attempt when node stage detects a stale CephFS mount during staging
- `cephfsPersistentRecovery=true` enables persistent node-local CephFS session recovery after node-plugin restarts and async repair on stale volume stats
- `cephfsKernelMounts=true` allows StorageClasses to request `cephfsMounter=kernel`
- `NodeGetVolumeStats` reports stale or disconnected CephFS mounts as `FailedPrecondition` so kubelet surfaces a precise restage-needed error instead of a generic internal stat failure
- static CephFS paths created with `sharedFilesystemPath` still reject expansion

## Volume expansion

The chart supports `allowVolumeExpansion`, and the controller deployment now includes the CSI external resizer sidecar required by Kubernetes for PVC resize workflows.

Current behavior:

- Controller expansion is supported for OpenNebula volumes that are attached to a VM (with `LimitBytes` enforced against the MiB-rounded target).
- Mounted filesystem expansion follows the [node expansion verification contract](docs/node-expansion.md#verification-contract).
- Block volumes do not require node-side filesystem expansion.
- CephFS shared-filesystem volumes support expansion for dynamic subvolumes by default and verify post-resize quota readback (respecting `LimitBytes` when set).
- Static CephFS paths created with `sharedFilesystemPath` are not expandable.
- Detached disk growth is rejected, including when the legacy `detachedDiskExpansion` gate is set to `true`.
- Shrinking remains unsupported for disk and CephFS paths.

See the [upgrade safety contract](docs/opennebula-74-upgrade.md) for verified capacity restoration, detach prerequisites and the expansion procedure for legacy disks.

Node resize convergence can be tuned with:

- `driver.nodeExpand.verifyTimeoutSeconds` (`ONE_CSI_NODE_EXPAND_VERIFY_TIMEOUT_SECONDS`, default `120`)
- `driver.nodeExpand.retryIntervalSeconds` (`ONE_CSI_NODE_EXPAND_RETRY_INTERVAL_SECONDS`, default `2`)

For the legacy tolerance setting, see [node expansion compatibility](docs/node-expansion.md#verification-contract).

## Snapshots and clones

Disk-path data-management behavior:

- New disk `CreateSnapshot` requests return `Unimplemented` pending backend lifecycle qualification.
- Existing snapshot handles remain listable. See the [upgrade safety contract](docs/opennebula-74-upgrade.md) for snapshot deletion and source-retention requirements.
- PVC-to-PVC clone through CSI `VolumeContentSource.volume`
- the chart can deploy the external `csi-snapshotter` sidecar

See the [upgrade safety contract](docs/opennebula-74-upgrade.md) for clone provenance, capacity errors and lost-response handling.

Current limitations:

- restoring a new PVC from an OpenNebula image snapshot is not supported by the current backend path
- CephFS snapshots and clones remain alpha-off by default, but can be enabled with `cephfsSnapshots=true` and `cephfsClones=true`
- CephFS clone restore requires a dynamic CephFS volume source or a CephFS snapshot source

## Topology accessibility

Topology accessibility is enabled by default. Chart configuration is documented in the [feature-gate reference](helm/opennebula-csi/README.md#feature-gates).

When `topologyAccessibility=true`:

- the plugin advertises CSI `VOLUME_ACCESSIBILITY_CONSTRAINTS`
- the node plugin reads the Kubernetes Node label `topology.opennebula.sparkaiur.io/system-ds`
- `NodeGetInfo` and selected-node provisioning use the same live Node topology lookup
- Disk `CreateVolume` responses advertise the selected datastore's effective compatible system datastores in `accessible_topology`. CephFS create, clone, and snapshot restore responses omit `accessible_topology` because placement is node-agnostic.
- disk provisioning honors CSI Requisite as a placement constraint. A verified selected node narrows that constraint. Without a selected node, CSI Preferred orders eligible datastores and allows fallback to the remaining eligible datastores

Operational requirements:

- when enabled, the inventory controller maintains `topology.opennebula.sparkaiur.io/system-ds` from each node VM's system datastore; otherwise maintain this label yourself
- when verified provider topology conflicts with a label whose ownership cannot be established, inventory preserves the label and sets `topology.opennebula.sparkaiur.io/system-ds-conflict` to `true`. CSI returns retryable `Unavailable` from `NodeGetInfo` and rejects the node for topology-dependent placement whenever the conflict key is present, regardless of its value. Inventory removes the key when it verifies that the topology label agrees with the provider
- ensure the node DaemonSet service account can `get` `nodes`
- for standalone tests without a Kubernetes runtime or selected PVCs, `ONE_CSI_NODE_TOPOLOGY_SYSTEM_DS` can supply a canonical datastore ID. In-cluster tests should set the Node label

Inventory reports `TopologyResolved=True` only when its Node observation has a valid system datastore label, no conflict key, and no deletion timestamp, and topology reconciliation succeeded. The raw labels in `status.kubernetes.labels` can still show the observed conflict or invalid value when `status.storage.topologySystemDatastore` is empty.

Example objects:

- VolumeSnapshotClass: [examples/volumesnapshotclass.yaml](examples/volumesnapshotclass.yaml)
- VolumeSnapshot: [examples/volumesnapshot.yaml](examples/volumesnapshot.yaml)
- PVC clone: [examples/pvc-clone.yaml](examples/pvc-clone.yaml)

## Metrics and Prometheus

The Helm chart can now expose Prometheus-scrapable CSI sidecar metrics and driver-native metrics.

Sidecar metrics are exposed for:

- `csi-provisioner`
- `csi-attacher`
- `csi-resizer`
- `csi-node-driver-registrar`

These metrics cover CSI controller and node operations such as provisioning, attaching, resizing, request latency, and sidecar work-queue behavior.

Driver-native metrics add low-cardinality counters and gauges for:

- operation totals and latency
- datastore selection outcomes
- attach validation outcomes
- CephFS subvolume operations
- snapshot operations
- preflight checks
- datastore free and total bytes

Important distinction:

- PVC object metrics should come from `kube-state-metrics`
- CSI operation metrics come from this chart

Examples of PVC object metrics you should expect from `kube-state-metrics`:

- `kube_persistentvolumeclaim_info`
- `kube_persistentvolumeclaim_status_phase`
- `kube_persistentvolumeclaim_resource_requests_storage_bytes`

Chart metrics behavior:

- metrics endpoints are enabled by default (`ONE_CSI_METRICS_PATH`, default `/metrics`, configures the driver HTTP scrape path; sidecars scrape at `/metrics` unless overridden independently)
- the chart creates scrape `Service` objects for controller and node metrics
- `opennebula_csi_operation_total` and `opennebula_csi_operation_duration_seconds` count and time each terminal RPC once using gRPC method and status names such as `ControllerPublishVolume` and `OK`
- queries for handler labels such as `controller_publish_volume` and `success` must use `opennebula_csi_handler_operation_total` and `opennebula_csi_handler_operation_duration_seconds` after upgrading from rc.7. Summing both families double-counts requests.
- optional `ServiceMonitor` objects can be enabled for Prometheus Operator environments
- standard Prometheus annotation-based scraping can also be used through `metrics.controller.service.annotations` and `metrics.node.service.annotations`

Relevant Helm values:

```yaml
metrics:
  enabled: true
  path: /metrics
  driver:
    enabled: true
    port: 9810
  controller:
    service:
      annotations: {}
      labels: {}
    serviceMonitor:
      enabled: false
      namespace: ""
      interval: 30s
      scrapeTimeout: 10s
      labels: {}
      annotations: {}
  node:
    service:
      annotations: {}
      labels: {}
    serviceMonitor:
      enabled: false
      namespace: ""
      interval: 30s
      scrapeTimeout: 10s
      labels: {}
      annotations: {}
```

If you are using Prometheus Operator, set:

```yaml
metrics:
  controller:
    serviceMonitor:
      enabled: true
  node:
    serviceMonitor:
      enabled: true
```

Example values enabling driver metrics and ServiceMonitors:

- [examples/driver-metrics-servicemonitor-values.yaml](examples/driver-metrics-servicemonitor-values.yaml)

## Preflight validation

The binary now supports a preflight mode that validates OpenNebula connectivity, datastore configuration, Ceph tooling, monitor reachability, referenced Kubernetes secrets, and optional CRD dependencies.
For local-backed StorageClasses, preflight also warns by default when `volumeBindingMode: Immediate` is used instead of `WaitForFirstConsumer`. Set `ONE_CSI_PREFLIGHT_LOCAL_IMMEDIATE_BINDING_POLICY=fail` to make the CLI check fail.

CLI example:

```bash
./opennebula-csi \
  --mode=preflight \
  --output=text \
  --preflight-datastores=111,300 \
  --preflight-node-stage-secrets=kube-system/cephfs-node-stage \
  --preflight-provisioner-secrets=kube-system/cephfs-provisioner \
  --require-snapshot-crds \
  --require-servicemonitor-crds
```

Helm can also run preflight as an optional Job. See the [chart preflight reference](helm/opennebula-csi/README.md#preflight) for release-blocking checks and [example values](examples/helm-values-preflight.yaml) to enable the Job.

## Feature gates

Stable features are enabled by default. Higher-risk features remain behind feature gates.

The chart renders the gates from [values.yaml](helm/opennebula-csi/values.yaml) into `ONE_CSI_FEATURE_GATES`. See the [chart reference](helm/opennebula-csi/README.md#feature-gates) for configuration and the [configuration source](pkg/csi/config/config.go) for the standalone binary's default `ONE_CSI_FEATURE_GATES` value.

- `detachedDiskExpansion` is retained for configuration compatibility; see [volume expansion](#volume-expansion) for its current restriction
- `cephfsExpansion` enables dynamic CephFS subvolume quota resize
- `cephfsSnapshots` enables CephFS snapshot RPCs
- `cephfsClones` enables CephFS PVC clone and snapshot restore flows
- `cephfsSelfHealing` controls stale CephFS remount attempts after a stale mount is detected during node stage
- `cephfsPersistentRecovery` controls node-local CephFS session persistence, startup recovery scans, and async stale-mount repair attempts
- `cephfsKernelMounts` allows StorageClasses to request `cephfsMounter=kernel`
- `localRWOAutoProtection` enables protect-only inferred maintenance for local RWO volumes when the last-good node is `NotReady`, `unschedulable`, or actively draining
- `topologyAccessibility` enables node topology lookup and disk `accessible_topology` responses

## Helm installation

Add the SparkAI chart repo:

The commands below use the historical stable channel. For the 0.6.0 candidate and qualified stable channels, follow the [upgrade runbook](docs/opennebula-74-upgrade.md).

```bash
helm repo add sparkai-opennebula https://sparkaiur.github.io/storage-provider-opennebula/charts/
helm repo update
```

### Option 1: Existing Secret

Create a Secret with the OpenNebula credentials:

```bash
kubectl -n kube-system create secret generic opennebula-csi-auth \
  --from-literal=credentials='oneadmin:changeme'
```

Install the chart:

```bash
helm upgrade --install opennebula-csi sparkai-opennebula/opennebula-csi \
  --namespace kube-system \
  --create-namespace \
  --values examples/helm-values-existing-secret.yaml
```

### Option 2: Inline credentials

This is supported for convenience, but an existing Secret is the recommended production path.

```bash
helm upgrade --install opennebula-csi sparkai-opennebula/opennebula-csi \
  --namespace kube-system \
  --create-namespace \
  --values examples/helm-values-single-datastore.yaml
```

## Helm values model

The chart no longer renders a fixed set of StorageClasses. Instead it accepts a `storageClasses[]` list and flexible deployment settings.

### Key values

- `credentials.existingSecret.name`
- `credentials.existingSecret.key`
- `credentials.inlineAuth`
- `driver.defaultDatastores`
- `driver.datastoreSelectionPolicy`
- `driver.allowedDatastoreTypes`
- `driver.env`
- `controller.resources`
- `controller.nodeSelector`
- `controller.tolerations`
- `controller.affinity`
- `controller.podAnnotations`
- `controller.attacher.workerThreads`
- `controller.attacher.retryIntervalStartSeconds`
- `controller.attacher.retryIntervalMaxSeconds`
- `controller.attacher.httpEndpointEnabled`
- `controller.attacher.extraArgs`
- `controller.extraArgs`
- `controller.extraEnv`
- `node.resources`
- `node.nodeSelector`
- `node.tolerations`
- `node.affinity`
- `node.podAnnotations`
- `node.extraArgs`
- `node.extraEnv`
- `imagePullSecrets`
- `storageClasses[]`
- `featureGates`
- `metrics.driver`
- `preflight`
- `snapshotter`
- `storageClassReconcile`

### StorageClass schema

Each item under `storageClasses` supports:

- `name`
- `annotations`
- `labels`
- `reclaimPolicy`
- `allowVolumeExpansion`
- `mountOptions`
- `volumeBindingMode`
- `parameters`

For StorageClass fingerprints, legacy adoption, and upgrade reconciliation, see the [chart StorageClass reference](helm/opennebula-csi/README.md#storageclasses).

## Example values files

- Single datastore by ID: [examples/helm-values-single-datastore.yaml](examples/helm-values-single-datastore.yaml)
- Multiple datastores with `least-used`: [examples/helm-values-multi-datastore.yaml](examples/helm-values-multi-datastore.yaml)
- Existing Secret with `default` alias: [examples/helm-values-existing-secret.yaml](examples/helm-values-existing-secret.yaml)
- Omni-oriented example: [examples/omni-values.yaml](examples/omni-values.yaml)
- Ceph RBD with Ceph System Datastore mode: [examples/helm-values-ceph-ceph-mode.yaml](examples/helm-values-ceph-ceph-mode.yaml)
- Ceph RBD with SSH System Datastore mode: [examples/helm-values-ceph-ssh-mode.yaml](examples/helm-values-ceph-ssh-mode.yaml)
- CephFS static RWX example: [examples/helm-values-cephfs-static.yaml](examples/helm-values-cephfs-static.yaml)
- CephFS dynamic RWX example: [examples/helm-values-cephfs-dynamic.yaml](examples/helm-values-cephfs-dynamic.yaml)
- Alpha feature-gate example: [examples/helm-values-feature-gates-alpha.yaml](examples/helm-values-feature-gates-alpha.yaml)
- Snapshotter/clone example values: [examples/helm-values-snapshotter.yaml](examples/helm-values-snapshotter.yaml)
- Preflight job example values: [examples/helm-values-preflight.yaml](examples/helm-values-preflight.yaml)
- CephFS node-stage secret example: [examples/cephfs-node-stage-secret.yaml](examples/cephfs-node-stage-secret.yaml)
- CephFS provisioner secret example: [examples/cephfs-provisioner-secret.yaml](examples/cephfs-provisioner-secret.yaml)
- Driver metrics + ServiceMonitor example values: [examples/driver-metrics-servicemonitor-values.yaml](examples/driver-metrics-servicemonitor-values.yaml)
- VolumeSnapshotClass example: [examples/volumesnapshotclass.yaml](examples/volumesnapshotclass.yaml)
- VolumeSnapshot example: [examples/volumesnapshot.yaml](examples/volumesnapshot.yaml)
- PVC clone example: [examples/pvc-clone.yaml](examples/pvc-clone.yaml)
- CephFS RWX demo workload: [examples/demo-busybox-cephfs-rwx.yaml](examples/demo-busybox-cephfs-rwx.yaml)
- Omni-oriented Ceph example: [examples/omni-values-ceph.yaml](examples/omni-values-ceph.yaml)
- Staging-lab Omni Ceph example: [examples/omni-values-staging-ceph.yaml](examples/omni-values-staging-ceph.yaml)

## Omni deployment notes

For Omni on OpenNebula, the common pattern is:

1. Create or reference an existing Secret with `ONE_AUTH`
2. Set `driver.defaultDatastores` to the datastores that Omni should consume
3. Create one or more StorageClasses under `storageClasses[]`
4. Use StorageClass-specific `parameters` to tune the underlying datastore behavior

The driver currently validates configured provisioning datastores against the allowed datastore type list, which defaults to `local,ceph,cephfs`.
For OpenNebula local-style datastores, the driver treats `local`, `fs`, `fs_lvm`, and `fs_lvm_ssh` as local-compatible.
Provisioning targets still need to be OpenNebula `IMAGE` or `FILE` datastores. `SYSTEM` datastores cannot be used for `CreateVolume`.
If you want PVC resizing in Omni, set `allowVolumeExpansion: true` on the relevant StorageClasses and ensure workloads are using attached volumes when expansion is requested.
If you need CephFS-backed filesystem semantics, use a CephFS-enabled StorageClass with node-stage and provisioner secrets wired in.

For Ceph-backed Omni deployments:

1. Create the OpenNebula Ceph Image Datastore and, if needed, the Ceph System Datastore.
2. Ensure Ceph prerequisites are satisfied on the frontend and hypervisor nodes.
3. Set `driver.defaultDatastores` or StorageClass `datastoreIDs` to the Ceph Image Datastore IDs.
4. Keep `driver.allowedDatastoreTypes` including `ceph`.
5. If workloads run in SSH System Datastore mode, expect OpenNebula SSH mode limitations for Ceph-backed images.

For CephFS-backed Omni deployments:

1. Create a `FILE` datastore in OpenNebula and add the SparkAI CephFS attributes to its template.
2. Set `driver.defaultDatastores` or StorageClass `datastoreIDs` to the CephFS datastore IDs.
3. Add node-stage and provisioner secret refs to the StorageClass parameters.
4. Use `sharedFilesystemSubvolumeGroup` for dynamic CephFS provisioning or `sharedFilesystemPath` for static CephFS provisioning.
5. Keep the default `cephfsMounter=fuse` unless the Omni/Talos node image already exposes kernel CephFS client support. Only then enable `cephfsKernelMounts=true` and set `cephfsMounter=kernel`.
6. Use `ReadWriteOnce`, `ReadOnlyMany`, or `ReadWriteMany` on the PVC as needed.
7. Validate the resulting deployment with [examples/demo-busybox-cephfs-rwx.yaml](examples/demo-busybox-cephfs-rwx.yaml).

## Staging validation gate

The repo retains legacy staging tools for approved isolated disposable clusters:

- a local validation script: `hack/validate-staging-cephfs.sh`
- a manual GitHub Actions workflow: `.github/workflows/staging-cephfs-validation.yaml`
- the workflow builds and pushes an ephemeral `ghcr.io/sparkaiur/opennebula-csi:staging-<sha>` image, but does not supply the installer's new approval, cluster UID and digest inputs; it cannot complete validation as configured

See the [upgrade runbook](docs/opennebula-74-upgrade.md) for the isolated-lab boundary and current qualification procedure.

Local staging runs can override the deployed image with:

- `CSI_IMAGE_REPOSITORY`
- `CSI_IMAGE_TAG`
- `CSI_IMAGE_DIGEST`, required for immutable image selection

Required staging secrets for the workflow:

- `STAGING_KUBECONFIG_B64`
- `STAGING_ONE_XMLRPC`
- `STAGING_ONE_AUTH`
- `STAGING_CEPHFS_ADMIN_ID`
- `STAGING_CEPHFS_ADMIN_KEY`
- `STAGING_CEPHFS_NODE_USER_ID`
- `STAGING_CEPHFS_NODE_USER_KEY`

Sanitized staging-derived operator notes:

- local-style datastores should use `WaitForFirstConsumer` and be treated as placement-sensitive, not portable
- Ceph RBD volumes require the target VM to run on a compatible Ceph system datastore; a local `TM_MAD=local` system datastore is not a valid Ceph RBD attach target
- static CephFS paths must already exist before the claim is created
- dynamic CephFS expansion requires the standard CSI controller-expand secret refs on the StorageClass
- stale CephFS mounts surface as restage-needed errors in volume stats; with `cephfsPersistentRecovery=true` the node plugin now also queues an async remount/rebind attempt so most pods recover after the next kubelet retry instead of waiting for manual restage

## Local development

Build the binary:

```bash
go build ./cmd/opennebula-csi
```

Run the Go test suite:

```bash
go test ./...
```

Render the chart with example values:

```bash
helm lint helm/opennebula-csi
helm template opennebula-csi helm/opennebula-csi --values examples/helm-values-multi-datastore.yaml
helm template opennebula-csi helm/opennebula-csi --values examples/helm-values-ceph-ceph-mode.yaml
```

### Opt-in test suites

The default Go suite includes `TestFixtureCSISanity`, an offline serialized CSI contract subset. It does not establish native provider or device behavior. The full opt-in `TestDriver` suite remains separate.

These suites are disabled by default because they require real infrastructure:

- `RUN_CSI_SANITY_TESTS=1 go test ./pkg/csi/driver -run TestDriver`
- `RUN_OPENNEBULA_INTEGRATION_TESTS=1 go test ./pkg/csi/opennebula`
- `cd pkg/csi/test/e2e && RUN_OPENNEBULA_E2E_TESTS=1 go test -tags=e2e ./...`

## Release flow

Follow the [OpenNebula 7.4 upgrade runbook](docs/opennebula-74-upgrade.md) for candidate publication, native qualification (including candidate tags on `v7.4.2`), and stable promotion. Historical RC1 activation notes remain in the [supervised hpldb procedure](docs/opennebula-742-candidate.md#supervised-hpldb-rollout).

The [CephFS recovery](docs/cephfs-recovery.md) and [node expansion](docs/node-expansion.md) guides retain earlier release evidence and feature-specific checks. They do not replace the current qualification gates.

## Inventory Datastore Status

When the inventory controller is enabled, `kubectl get opennebuladatastores` is the operator-facing datastore inventory view.

- object names remain stable as `ds-<id>`
- the displayed datastore `Name` comes from OpenNebula, not `metadata.name`
- `Status` values mean:
  - `Enabled`: healthy and explicitly referenced by at least one StorageClass
  - `Available`: healthy, not explicitly disabled, and not explicitly referenced by any StorageClass
  - `Disabled`: explicitly disabled through the datastore object
  - `Unavailable`: unhealthy, missing, invalid, backend-mismatched, or disabled in OpenNebula
- `Capacity` is rendered as `{available} / {total} ({usedPercent}%)`
- `Metrics` shows a compact fio summary when validation succeeded, otherwise `-`

Validation remains informational only and does not by itself make a datastore unavailable.

Provider-disabled datastores report `Invalid` health and `ProviderDisabled` provisioning conditions. Failed provider prerequisite observations report `LookupFailed` and `ProviderPrerequisiteUnknown`, distinct from a known disabled state.

## Inventory Operator Controls

- `spec.maintenanceMode=true` disables new provisioning for that datastore without renaming or deleting the object
- `spec.maintenanceMessage` is surfaced through datastore conditions so operators can see why provisioning is blocked
- `status.referencedByStorageClass`, `status.referenceCount`, and `status.storageClassDetails` make StorageClass risk visible directly in the CRD
- local-backed StorageClasses using `Immediate` are flagged in inventory and preflight
- `kubectl get opennebulanodes` now surfaces `displayState`, `systemDatastoreDisplay`, `StaleNodeMissing` (advisory missing/stale node reconciliation), hotplug cooldown visibility, and attached-volume summaries
- the inventory controller exports advisory `opennebula_csi_inventory_orphan_images` gauges for idle driver-owned images unreferenced in this cluster's PV census; because OpenNebula pools may be shared across multiple Kubernetes clusters (`hplsvc`, `bravo`, `hplzdev`), treat orphan and stale-node outputs as advisory only unless corroborated across all clusters sharing that OpenNebula instance

## CLI and Operator Commands

The `opennebula-csi` binary supports the following `--mode` values:

- `driver` (default): runs the CSI controller (`--nodeid=""`, requiring `ONE_XMLRPC`/`ONE_AUTH`) or node plugin (`--nodeid=<node>`, honoring `--maxVolumesPerNode`, running without `ONE_AUTH` or `ControllerServer`)
- `preflight`: validates OpenNebula connectivity, datastores, Ceph tooling, secret refs, pending StorageClasses, and CRD prerequisites
- `storageclass-reconcile`: reconciles chart-managed `StorageClass` specs and fingerprints
- `inventory-controller`: reconciles `OpenNebulaDatastore`, `OpenNebulaNode`, and `OpenNebulaDatastoreBenchmarkRun` resources
- `inventory-validate`: creates a datastore benchmark run, waits for completion, and prints a compact JSON summary (`--datastore-id`, `--storage-class`, `--size`, `--access-modes`, `--fio-args`)
- `support-bundle`: prints a JSON support snapshot including effective config, feature gates, leadership settings, hotplug cooldown snapshots, datastore/node inventory, StorageClass audit data, volume-health diagnostics, VolumeAttachments, and recent Events
- `volume-health`: prints focused JSON diagnostics for PV/PVC/VolumeAttachment (`--volume-id`, `--pv`, `--pvc`) plus any node-local disk or CephFS session state visible from the container
- `hotplug-diagnose`: reports per-node hotplug queue diagnostics (`--hotplug-node`)
- `local-disk-sessions`: dumps sanitized node-local RWO session state from a node plugin pod
- `local-disk-reprobe`: reprobes and optionally cleans up a stale node-local disk stage path (`--volume-id`, `--allow-published-reprobe`)

Examples:

```bash
go run ./cmd/opennebula-csi \
  --mode=inventory-validate \
  --datastore-id=111 \
  --storage-class=opennebula-default-rwo \
  --access-modes=ReadWriteOnce \
  --size=1Gi

go run ./cmd/opennebula-csi --mode=support-bundle > support-bundle.json

go run ./cmd/opennebula-csi \
  --mode=volume-health \
  --pvc=s3/data1-minio-pool-0
```

## Upstream

This project is derived from the OpenNebula storage provider. The fork keeps the Apache 2.0 license and focuses on SparkAI-specific OpenNebula and Omni requirements.
