# Changelog

## v0.6.0-rc.9.one.7.4.2, 2026-12-28

- Ceph same-node retention recognizes a single Kubernetes `Unused=False` PVC condition without mistaking it for an unfinished resize. Canceled requests release partial operation locks promptly.
- Disk publish handler metrics record one outcome after any placement retry. A provider rejection now counts as `failed_precondition` when that is the returned status. Logs and Sentry distinguish PV annotation changes and Ceph retention capacity failures.

## v0.6.0-rc.8.one.7.4.2, 2026-12-21

- [Node inventory](docs/opennebula-742-candidate.md#node-inventory-after-rc7) reads current VM history with up to three concurrent readers. A slow VM preserves its last observation while other nodes refresh. Sentry distinguishes provider deadlines from Kubernetes timeouts.
- CephFS rejects changes to the persisted mounter before unstage and verifies kernel recovery prerequisites before teardown. Operators can opt into [sampling repeated FUSE group lookup diagnostics](docs/cephfs-recovery.md#cephfs-mounter-selection-and-fuse-diagnostics).
- Concurrent node stats requests for the same volume and path share a bounded probe. Different pod paths keep their own mount verification.
- CephFS admission silently skips system datastore affinity. Datastore prerequisite errors now report `PrerequisiteFailed` with the detailed reason in `ProvisioningFeasible`.
- The operation counter and histogram now contain one observation per terminal RPC. Existing snake-case handler labels moved to `opennebula_csi_handler_operation_*`.

## v0.6.0-rc.7.one.7.4.2, 2026-12-15

Stability, controller failover, CephFS subpath/recovery safety, Sentry signal hygiene, and Spark CI runner remediation on OpenNebula `7.4.2` (`7.4.2-1` numeric package revisions):

- **Controller leadership, cooldown persistence & lock safety**: Bind background reconciler passes, recovery workers, publish/unpublish background dispatches, and `HotplugQueueManager` dedupe keys to monotonic leader-election terms so queued work cannot mutate after leadership loss; keep startup cooldown loading read-only and convert expired cooldown cleanup to CAS against local state and persisted object UID/value; eliminate cancellation data races on recovery episode state by publishing immutable result snapshots and switch volume/expand RPC locks to `AcquireContext`.
- **CephFS subpath fencing, node recovery & GOCA HTTP cleanup**: Require dynamic mode, strict datastore identity, and live `subvolume getpath` matching `handle.Subpath` (serialized by backing name) before CephFS subvolume delete or resize; require explicit versioned transport policy on persisted kernel CephFS recovery sessions (refusing silent `prefer-crc` fallback when transport remains unknown); defer resolved DNS endpoint persistence until stale stage removal and mount verification complete; isolate corrupt session records during sweeps, harden typed-absence GC checks, and debounce transient K8s PV list failures before emitting `CaptureError`; return `NotFound` before `FailedPrecondition` on removed pod mounts in `NodeGetVolumeStats`; close GOCA non-2xx HTTP response bodies via `CloseClientErrorResponse` across `vm_lookup` and `persistentdisk` call sites.
- **Sentry classification & inventory resilience**: Add `delete_volume_cleanup_error`, `datastore_topology_mismatch`, `sharedfs_pv_ownership_unverified`, `kubernetes_api_transient`, and `opennebula_transport_transient` classifications to `pkg/csi/telemetry/sentry.go` and include bounded `error_reason` tags in `CaptureError` fingerprints; split `node_sync` 10s VM pool vs 2s per-node point lookup budgets with transient-only retries; validate inventory leader-election lease durations at startup (`leaseDuration > renewDeadline > 1.2 * retryPeriod`); debounce single-tick transient DNS/transport failures during datastore sync.
- **CI runners, promotion digest pinning & docs**: Complete migration to Spark ARC runners (`spark-ci`, `spark-build`, `spark`) with 6-shard `pkg/csi/driver` `-race` tests and parallel Python tooling checks; move `promote-csi.yaml` `UV_CACHE_DIR` to step `env`, grant `pages: write` + explicit Pages build triggers in `hack/publish_rc1.py`, and add bounded `gh-pages` push retries; remove `release-csi.yaml` `cache-from`/`cache-to` GHA export on candidate builds, pin `go-version: '1.27.4'` consistently, raise CI/release timeouts (`60m`), guard Buildx TLS variables safely, enforce `chartArchiveSHA256` pinning end-to-end across inline qualification projection (`hack/qualification_projection.py`, `hack/check_committed_chart.py`), and update `AGENTS.md`, `README.md`, and `docs/`.

## v0.6.0-rc.6.one.7.4.2, 2026-12-14

Wave 1–3 audit remediation, pre-release stability sprint, and qualification hardening for OpenNebula `7.4.2` (including `7.4.2-1` numeric package revisions):

- **Pre-release stability fixes**: Preserve `ms_mode=secure` and `recover_session=*` during CephFS session reconstruction instead of relaxing to `prefer-crc` (`N1`); decode standard OpenNebula 7.4 `<SNAPSHOTS>` scalar metadata (`ALLOW_ORPHANS`, `CURRENT_BASE`, `NEXT_SNAPSHOT`) separately so `DeleteVolume`/snapshot listing succeed when zero `<SNAPSHOT>` rows exist (`R1`); gate `csi-snapshotter` and `--require-snapshot-crds` on effective `cephfsSnapshots` + `cephfs` support so default installs do not crash-loop (`R2`); randomize all sibling `.tmp-*` session/intent files (`N3`), support kubelet's global block stats alias (`N4`), coalesce per-volume `NodeGetVolumeStats` workers (`N5`), add pre-upgrade/crash local block unpublish recovery (`N2`), canonicalize direct `unix.Mount` VFS options (`N9`), validate `node.healthzPort` ranges/collisions (`N11`), enforce root `IMAGE/FS` & omitted-`devPrefix` replay compatibility (`G2a`/`G2b`), allow idempotent MiB-rounded resize retries (`G3`), resolve `HotplugQueueManager` namespace (`K1`), wire atomic leader state reload + term cancellation (`L1`/`L2`), isolate foreign webhook claims (`W1`–`W3`), bound inventory retry budgets (`I1`–`I3`), preserve `ErrorInfo` on `unsentCleanupFailure` (`T1`), and enable compact candidate-tag attestations + published artifact provenance binding (`R2`/`R3`).

- **Direct kernel CephFS mount security & node safety**: Replace direct `mount -i -o ...,secret=...` `argv` execution with a fenced non-argv self-exec `unix.Mount` helper (`internal-cephfs-mount`) reading `0600` non-symlink credentials via `openat`; keep `mount.ceph` `secretfile=` as primary; check `cephfsKernelMounts` gate first in preflight; harden `durableSharedFilesystemWrite` (`O_EXCL`/`O_NOFOLLOW`) and redact rejected mount option values; verify kernel source/subpath/fstype on stage reuse and keep mandatory `ro` monotonic; make `NodeGetVolumeStats` cancellable/owned and route shared I/O errors separately from local-disk recovery; preserve `DeadlineExceeded`/`Canceled` through `NodeUnpublishVolume`/`NodeUnstageVolume`; cache datastore monitors separately from per-volume stage options; reserve `node.healthzPort` (`9808`) cleanly under `hostNetwork` and gate wildcard metrics when disabled; reject invalid shared-handle block `NodeExpandVolume` requests before raw-block echo.
- **Hotplug, `ControllerPublishVolume` race, quarantine & `devPrefix` safety**: Allow one bounded pre-mutation re-admission in `ControllerPublishVolume` when async placement annotations fill (`OPENNEBULA-CSI-H`); prevent metadata-only `READY`/zero-owners censuses from clearing unexpired physical LV host-artifact holds; convert quarantine/snapshot ConfigMap deletions to observed CAS removal while retaining `DeleteConfigMapKey` `MergePatchType` semantics; bound hotplug validation and cancellable lock acquisition inside queue active/headroom budgets (`HotplugQueueManager`); align active-transfer LCM detection across hotplug diagnosis; re-read live image `DEV_PREFIX` and VM `q35`/SCSI bus on attach retries before `DiskAttachContext`.
- **`CreateVolume` replay, expansion, snapshots & bounded telemetry**: Reject incompatible clone lineage, validation markers, filesystem, shareability, or `DEV_PREFIX` on ordinary `CreateVolume` replay; enforce `LimitBytes` bounds (including MiB round-up and CephFS quota readback) and preserve expansion context deadlines; reject malformed non-empty `<SNAPSHOTS>` XML containers, enforce `SourceVolumeID` filtering in `ListSharedSnapshots`, and scope `CREATE_DELETE_SNAPSHOT` capability to enabled creation; add bounded `csi.opennebula.io` `ErrorInfo` reasons (including `hotplug_transfer_in_progress`, `topology_label_missing`, `cephfs_mount_stale`, `cephfs_mount_io_error`, `local_disk_stale`, `sharedfs_*_deadline`, `publish_placement_race`, `publish_pv_read_error`, `delete_volume_*`, and `etcd_request_timeout`) + `backend` tags to Sentry capture.
- **Inventory, leadership, webhook & qualification/CI**: Preserve healthy node topology labels on transient provider pool failures; reduce idle 30s `OpenNebulaNode` / diagnostics ConfigMap write churn (`LastObservedAt`/`AgeSeconds` rate-limiting + RV retries); expose configurable `45s/30s/10s` inventory leader lease timings; close the controller leadership late-reload race with election generation binding; align admission webhook timeouts to `10s` and fail closed on unreadable managed claims; support `7.4.2-1` numeric package revisions across `hack/` qualification and compatibility validators (`release_version.py`, `upgrade_evidence.py`, `qualification_projection.py`, `release_compatibility.py`) and enable successor candidate-tag native qualification in `.github/workflows/native-qualification.yaml`; tighten CI/staging workflow credentials and `-race` package coverage.

## v0.6.0-rc.5.one.7.4.2, 2026-12-13

OpenNebula `7.4.2` candidate extending CephFS mounts, active hotplug transfer polling, quarantine GC, and inventory diagnostics:

- Add opt-in direct kernel CephFS mount path (`cephfsKernelMounts=true`, `cephfsMounter=kernel`), enabling `hostNetwork: true` and `ClusterFirstWithHostNet` on node pods when configured.
- Extend active hotplug transfer polling windows (`ONE_CSI_HOTPLUG_ACTIVE_TRANSFER_MAX_TIMEOUT_SECONDS`, default `3600s` capped by queue/RPC deadlines) and add per-PV/verified-PVC opt-in `storage-provider.opennebula.sparkaiur.io/migrate-dev-prefix: "sd"` migration.
- Filter stale VM error timestamps from host-artifact quarantine decisions and run periodic quarantine state GC.
- Add advisory `opennebula_csi_inventory_orphan_images` audit metrics and stale/missing node status reporting (`StaleNodeMissing`) in inventory controller.
- Migrate GitHub workflows to Spark ARC runners and update chart tests for Helm v3/v4 compatibility.

## v0.6.0-rc.4.one.7.4.2, 2026-12-12

*(Distinct from legacy 7.4.0 `v0.6.0-rc.4` below.)*

- Phase 1 correctness, safety, and telemetry hardening on `v7.4.2`: enforce `CreateVolume` replay ownership and disk snapshot ownership/dual filters; stabilize `ListVolumes` continuation pagination; preserve `DEV_PREFIX` and re-check free space on clones/creates; verify quota readback on CephFS expansion; gate webhook projection and pod-reference checks on physical detach; fence node shared-fs unpublish replay; add bounded Sentry `error_reason` classification and terminal gRPC operation metrics (`ONE_CSI_METRICS_PATH`).

## v0.6.0-rc.3.one.7.4.2, 2026-12-11

OpenNebula 7.4.2 release candidate adding default `virtio-scsi` (`sd`) block volume provisioning, `q35` SATA fallback protection, SCSI identity recovery, and online SCSI expansion rescanning.

- Default new block volume `devPrefix` to `"sd"` (`virtio-scsi`) when omitted in `CreateVolume` and `VolumeContext`, reserve `CONTEXT/TARGET` case-insensitively in `nextAvailableDiskTarget`, and pass `discard` (`"unmap"` / `"ignore"`) to OpenNebula `vm.diskattach`.
- Add `driver.diskBus.{defaultDevPrefix,q35SCSIGuardMode,virtioSCSIMigrationOverride}` controller configuration (gated off node DaemonSet pods).
- Harden `q35` and implicit-`q35` (omitted `OS/MACHINE` on `x86_64`) detection: require `OS/SD_DISK_BUS="scsi"` instead of trusting `RAW` XML alone, validate `VIRTIO_SCSI_QUEUES`, `devPrefix`, and `q35SCSIGuardMode`, defer `DEV_PREFIX` image updates until after publish admission succeeds, and reconcile `DEV_PREFIX` on newly cloned images.
- Extend `OpenNebulaNode.status.opennebula` (`machine`, `sdDiskBus`, `virtioSCSIQueues`, `virtioSCSIReady`), `VirtioSCSIReady` conditions, and the `SCSIReady` printer column; filter `strict` `vm_virtio_scsi_readiness` preflight failures to schedulable worker nodes and audit pending StorageClass updates before `storageclass-reconcile` hooks run.
- Accept `virtio-*` <-> `scsi-*` `/dev/disk/by-id` transitions in node local-disk identity recovery when serial and filesystem UUID match, and write `"1\n"` to `/sys/dev/block/<maj>:<min>/device/rescan` on `NodeExpandVolume` capacity-lag retries.

### Migration notes

See the [virtio-scsi VM preparation and migration guide](docs/virtio-scsi-vm-preparation.md) for full details:

1. **Apply CRD updates**: Install the updated [opennebulaNodes CRD](helm/opennebula-csi/crds/opennebulaNodes.storageprovider.opennebula.sparkaiur.io.yaml) so `OpenNebulaNode` exposes `SCSIREADY` and `virtioSCSIReady`.
2. **Prepare OpenNebula VMs**: New `q35` templates need `OS = [ ARCH = "x86_64", MACHINE = "q35", SD_DISK_BUS = "scsi" ]` and `FEATURES = [ GUEST_AGENT = "YES", VIRTIO_SCSI_QUEUES = "auto" ]`. Existing VMs require cordon/drain, `onevm poweroff`, `onevm updateconf` (preserving `CPU_MODEL`, `GRAPHICS`, `OS` including `UUID`, and `FEATURES` together), and `onevm resume`.
3. **Roll out guard modes safely**: Upgrade with `driver.diskBus.q35SCSIGuardMode: "warn"`, convert worker VMs until `kubectl get opennebulanodes -o wide` shows `SCSIREADY=true`, then switch to `"strict"`.
4. **Existing `vd` PVs**: Immutable `vd` PVs continue working alongside `sd` PVs. To migrate existing `vd` PVs in place after workers have `SD_DISK_BUS="scsi"`, set `driver.diskBus.virtioSCSIMigrationOverride: true` and restart workload pods; to recreate existing StorageClasses with `devPrefix: "sd"`, coordinate `storageClassReconcile.enabled: true` or add a new StorageClass.
5. **Guest UNMAP / TRIM**: `parameters.discard: "unmap"` configures hypervisor pass-through; reclaiming freed blocks in Ceph RBD also requires `mountOptions: ["discard"]` on the `StorageClass` or periodic guest `fstrim`.

## v0.6.0-rc.1.one.7.4.2, unreleased

First candidate for OpenNebula 7.4.2, built on the published RC4 source. Native qualification remains open. See the [7.4.2 candidate notes](docs/opennebula-742-candidate.md) for provider evidence, activation requirements and open gates.

- Admit Ceph Publish after Node replacement, marker readback and release verification on OpenNebula 7.4.2. See the [provider version matrix and RC4 rollback behavior](docs/opennebula-742-candidate.md#driver-behavior-by-provider-version).
- Add 7.4.2 regressions for the existing persistent growth prerequisite.
- Skip unchanged datastore and node observation status writes. See [which writes still recur](docs/opennebula-742-candidate.md#inventory-status-writes).
- Align the chart version, appVersion and default driver image tag with this candidate.
- Refuse conflicting datastore inventory identities and verify the VM and disk again before recording completed expansion.
- Reserve a separate name for new internal CephFS clone seeds. Keep ambiguous legacy snapshots and clean up only owned seeds with verified terminal outcomes.
- Keep observed Ceph attachment identity during static PV rebind until the provider proves release.
- Add [exact OpenNebula patch records](docs/release-compatibility.md) that bind candidate intent or native-verified stable scope to approved release readback and immutable artifacts.
- Accept candidate tags that name their OpenNebula target, such as `v0.6.0-rc.1.one.7.4.2`, in the publication guard and the record helper. Legacy `-rc.N` candidates and the `v0.6.0` stable name are unchanged. A record is rejected when its tag and its approved provider patch differ.
- Reject a native receipt whose provider patch differs from the target named by its candidate. Native qualification, stable promotion, and stable chart packaging enforce this directly.
- Scope preflight CephFS Secret reads to configured names and namespaces. See [grant retention](docs/ceph-bridge-identities.md#failed-hook-retention) and [cleanup for leftover or restored grants](docs/ceph-bridge-identities.md#preflight-grant-cleanup).
- Audit pending StorageClasses in mandatory preflight and use controller datastore defaults for that audit. See [preflight configuration](helm/opennebula-csi/README.md#preflight) for compatible images, input limits and datastore settings.
- Defer missing StorageClasses to Helm and verify identity, deletion and ownership before recreating an existing class. Give the reconcile hook a dedicated identity and reduce controller StorageClass and node PVC permissions. [StorageClass reconciliation](helm/opennebula-csi/README.md#storageclasses)
- See [hook failure and retry guidance](docs/ceph-bridge-identities.md#hook-authorization-failures) and [reconcile identity cleanup](docs/ceph-bridge-identities.md#reconcile-identity-cleanup) before retrying a failed upgrade.
- Replace source-text test checks with the packaged chart's exact template bytes and the driver's resolved feature-gate defaults, including `localRWOAutoProtection`.
- Verify stable image tags through structured [registry readback](docs/release-compatibility.md#read-back-the-published-release) and package the chart from the qualified Git tree.
- Validate complete [runtime image digests](docs/opennebula-74-upgrade.md#runtime-image-evidence) in native qualification and rollout supervision.
- Keep native receipts in [operator custody](docs/release-compatibility.md#native-qualification-evidence-custody). Add reviewed hashes for public qualification, tighten stable workload evidence, and publish a summary with the promoted chart.
- Keep stable promotion on hold where the complete qualification projection exceeds the workflow dispatch limit. See the [open release workflow gate](docs/release-compatibility.md#native-qualification-evidence-custody).

## v0.6.0-rc.4

- Require observed Ceph publish or stage history for same-node logical retention, reject unknown backend and repair evidence, and preserve explicit manual recovery behavior.
- Restrict attachment cleanup to owned resources, condition stale-VA deletion on fresh identity and provider absence, and block physical detach until current consumers, node use and protection controls permit it. Report cleanup only after provider readback.
- Add a separate, single-writer Ceph Publish path after verified same-name Node replacement. It records an exact pending attempt and selected-disk marker for one independently admitted attach, proves that attempt on recovery without replaying it, and preserves ordinary orphan/detach settlement. Same-node automatic retention remains zero-write. See [scope](docs/ceph-same-node-recovery.md#scope).
- Fail closed on unreadable volume quarantine and node device-report evidence, surface failed cleanup of unsent Ceph attach preparations to the CSI caller, require provider-observed identity for image ID 0 detaches, and bind reconciler grace timers to Node UID and VM ID.
- Keep support-bundle collection read-only and validate the StorageClass reconciliation render through typed resources and its executable consumer. RC3 artifacts remain frozen; publication and native qualification remain separate gates.

## v0.6.0-rc.3, unreleased

- Prepare a new qualification candidate containing the reviewed node expansion contract, mounted-device binding, operation-specific provider growth prerequisite and deadline fixture correction. Align chart, application and default driver image versions without changing runtime behavior.
- Preserve RC1/RC2 artifacts and failed native receipts. Publication, hpldb-only rollout approval, native expansion/reattach qualification and the 24-hour observation remain separate gates.

## Unreleased test reliability

- Synchronize node expansion deadline injection with the actual RPC command context. Preserve deadline status and mutation assertions without relying on parent-to-child cancellation scheduling. Production behavior and native qualification gates are unchanged.

## Unreleased provider growth prerequisite

- Add an operation-specific [persistent growth prerequisite](docs/opennebula-74-upgrade.md#provider-growth-metadata-prerequisite-2026-11-13), including restoration, while retaining basic OpenNebula 7.4.0 support. See that contract for allowed growth, mutation limits and open native gates.
- Preserve actionable FailedPrecondition for publish restoration prerequisites and context error identity through queued direct and embedded post-attach restoration.

## Unreleased Btrfs mounted-device binding

- Require a block source for every nonempty observed mount type before local-image shortcuts. See [mounted-filesystem source requirements](docs/node-expansion.md#real-mounted-filesystem-sources).
- Associate the actual mounted Btrfs filesystem with its capacity device using read-only kernel FS_INFO and sysfs block membership. Pin its FSID and mounted device identity through capacity reads and waits.
- Reject missing, changed or ambiguous membership before resize; preserve single-device Btrfs with default device ID 1 and existing ext4/XFS checks. Local fixtures do not establish native Btrfs qualification.

## Unreleased node expansion correction

- Revalidate pinned mount and captured source identities at filesystem child execution, after resize and after statfs. Reject observed binding changes without mutation or false success, preserving cancellation through mount-utils errors.
- Correct node expansion completion for the pinned mount-utils dependency. This supersedes the v0.5.29 geometry check; see the [node expansion contract](docs/node-expansion.md#verification-contract).
- Honor cancellation during filesystem commands and device-capacity waits, and recheck it before acknowledging success. Native expansion and ordinary reattach acceptance remain pending.
- Bind node expansion capacity and filesystem resize to the same observable backing device. Accept device aliases, reject missing or mismatched staging/published bindings, and refresh identity after capacity waits and reads.

## v0.6.0-rc.2, unreleased

- Accept explicitly bound Ceph bridge IP/name aliases using versioned operator configuration tied to a non-secret datastore fingerprint and current registered host IDs/names. Verify every upstream-selectable bridge before allocation; a healthy member cannot mask an unknown or ineligible endpoint.
- Share the parsed policy across preflight, runtime and inventory. Expose the required fingerprint through read-only preflight diagnostics without treating host eligibility as Ceph authorization.
- Preserve raw provider BRIDGE_LIST whitespace for validation. Require bridge prerequisites and datastore authorization before clone identity metadata writes, including legacy sources and inherited retry targets.
- Give preflight bootstrap resources, both Jobs and reconcile inputs release-revision names. Retain failed Jobs and their inputs across later revisions without TTL cleanup.
- Preserve the RC1 failure evidence and require fresh RC2 publication/native qualification. See [bridge identity contract](docs/ceph-bridge-identities.md).

## v0.6.0-rc.1

- Reject unrecorded or pending expanded-disk detach, retain lookup rejections through queue prechecks, require literal evidence booleans, and pin workflow Helm installers to v3.21.4.

- Separate requested-VM attachment and capacity checks from global ownership, preserving approved moves and shared readers; distinguish disabled datastores from unknown prerequisites.

- Pause attachment reconciliation on unknown provider observations and retain sticky holds; only typed absence can authorize absence handling.

- Move to the OpenNebula 7.4 GoCA SDK, Go 1.27.4, Kubernetes 0.36.6 libraries, CSI 1.13 and current storage sidecars.
- Preserve holds on uncertain provider evidence; pin known IDs, observe nonforced deletion, verify attached resize completion and restore verified capacity on reattach.
- Reconcile clone retries through atomically inherited durable origin metadata. Reject new disk snapshots and detached growth until lifecycle qualification.
- Revalidate datastore authority at allocation and report disabled/unknown Ceph bridge feasibility.
- Add digest images, configurable probes, webhook readiness/self-exclusion, retained mandatory preflight failures, supervised OnDelete rollout and release qualification gates.
- Serialize publish restoration and verified-capacity writes with explicit expansion; preserve clone capacity/provenance errors in CSI responses.
- Verify capacity on publish retries, reconcile clone targets before source growth limits, bind qualification readbacks to each cluster, and pin stable release tags to the qualified source.
- Render snapshotter v8.7.0 or its frozen digest while preserving ordinary legacy overrides; keep node replacement OnDelete.
- Native qualification and ordered24h cluster observation remain pending. See [upgrade runbook](docs/opennebula-74-upgrade.md). Inventory batching/write reduction is a separate follow-up.

## v0.5.29, unreleased

- Apply recovery authority and identity verification to raw-block publishing, including already-bound targets, before confirming recovery or exposing the device.
- Preserve recovery authority after uncertain provider failures, retire verified released legacy repair markers conditionally, advance snapshot revisions for empty clears, and exclude unrelated foreign CSI mounts from CephFS discovery.
- Block automatic detach of metadata-attached disks; retain wrong-device evidence and bind confirmation to the observed recovery episode.
- Reconstruct owned CephFS sibling binds across absent stages and older superblocks before recovery.
- Persist hotplug snapshots independently per node with deadlines, ordering and bounded retries; keep history API writes outside the shared cache lock.
- Derive runtime repair from durable device reports, require current bounded manual mode for forced reprobe, and preserve benchmark admission across restart.

- Verify mounted filesystem expansion using filesystem geometry instead of statfs capacity, which excludes ext4 metadata. This fixes fully expanded 40 GiB volumes remaining in NodeResizeError and blocking pod startup.
- Require the full requested block-device size before running the filesystem resizer. The legacy byte-tolerance setting remains accepted but is ignored.
- Fail closed when resize or geometry inspection fails; retain bounded retries for incomplete growth.
- Add a regression using the exact Frauditor disk and statfs sizes, plus undersized-device and error-path tests.

For candidate checks and evidence, see [node expansion verification](docs/node-expansion.md#validation).

## v0.5.28, 2026-09-09

- Fix recursive locking during stale CephFS publishing and serialize shared-volume lifecycle operations.
- Translate both Alpine/musl and glibc stat diagnostics into typed ENOTCONN errors; unknown probe failures do not authorize recovery.
- Run independent recovery attempts with deadlines and executable filesystem probes.
- Enforce explicit read-only publishes even when capability flags contain conflicting `rw` options.
- Reject symlink mount leaves and verify effective read-only/security flags after partial binds.
- Reconstruct missing session records before stale-stage recovery and require a mounted, healthy stage before reporting success.
- Verify kubelet volume metadata and mount identities before recovering shared mounts. Preserve known targets across restaging and discovery.
- Stop cleanup on unmount failure and remove only empty mountpoint directories.
- Persist cleanup intent across driver restarts and failed state writes; reject unstage while published targets remain.
- Retain the affected volume lock for an unreaped process without occupying a recovery worker.
- Supervise foreground CephFS clients, reap exited processes, and record their exits.
- Export a gauge for volumes with unresolved recovery failures.

See [release and rollout evidence](docs/cephfs-recovery.md) for publication, native validation, and observation status.
