# Changelog

Current source target is OpenNebula 7.4.0, with no direct OpenNebula host actions. This integration grants no native acceptance or feature waiver; affected persistent growth/reattach and the 24-hour observation remain open.

## Unreleased chart and StorageClass lifecycle review fixes

- Scope preflight CephFS Secret reads to the explicitly referenced names and namespaces. Helm attempts to clean up mandatory Secret grants after hook success or Job failure and manages advisory grants with the release.
- Advisory preflight requires each referenced Secret namespace to exist when Helm applies the grants. The Job's check outcome remains nonblocking by default. Helm may log and skip upgrade prune errors. For leftover grants, check current and pending manifests and rollback targets, verify ownership and the absence of active preflight consumers, and delete only authorized objects using their observed UIDs. [Preflight grant cleanup](docs/ceph-bridge-identities.md#preflight-grant-cleanup)
- Use the same cleanup procedure for legacy cluster-wide grants and grants restored by rollback or re-upgrade. An exact target that restores broader grants requires separate authorization and fresh readback afterward. Publication and unaffected clusters are independent. [Rollback and re-upgrade](docs/ceph-bridge-identities.md#rollback-and-re-upgrade)
- Leave missing StorageClasses to Helm in the pre-upgrade reconcile hook. The hook image, including any `storageClassReconcile.image` override, must support `--storageclass-reconcile-create-missing=false`. Older builds exit during flag parsing. Direct Go calls and the manual reconcile CLI create missing classes by default.
- Include pending chart StorageClasses in the mandatory preflight checks for local `Immediate` binding and CephFS kernel prerequisites on install and upgrade. Live classes take precedence by name, and malformed input fails preflight.
- Pass pending StorageClass data literally to the mandatory hook. The hook image, including any `preflight.image` override, must support `--preflight-require-pending-storageclasses`. Older images fail during flag parsing and block the release.
- Limit pending StorageClass input to audited fields and CSI Secret reference presence. Mandatory rendering fails if the encoded input exceeds 96 KiB after dollar escaping.
- Audit StorageClasses with provisioning datastore defaults independently of the preflight feasibility selector. Mandatory preflight with the `fail` policy can now reject existing local `Immediate` classes that were previously misclassified.
- Apply controller datastore overrides only to the mandatory StorageClass audit. Fail mandatory checks for unresolved datastores or unsupported effective selection policies.
- Require mandatory preflight to use the controller image reference or a mirror pinned to the same SHA-256 digest so the audit uses matching image-provided datastore defaults.
- Document that mandatory preflight runs after reconcile and that a failed check can leave recreated StorageClasses in place without hook rollback. Inspect the hook Job results and current StorageClass UID and spec, and correct the failed inputs before retrying.
- Delete chart-owned StorageClasses only with the verified UID and resourceVersion as preconditions. After an accepted delete, recreate only when a fresh read returns `NotFound`.
- Block adoption or recreation of a terminating StorageClass in both the manual CLI and Helm hook. Preserve unchanged and skipped results.
- Check the Helm manager label and actual release name and namespace before adopting or recreating a StorageClass. The CSI namespace override applies only to CSI ownership.
- Recreate a Helm-owned StorageClass only when the replacement keeps its exact Helm ownership claim.
- Run the StorageClass reconcile hook as a dedicated, hook-scoped ServiceAccount limited to the configured class names (plus unscopable create) and its own input ConfigMap. Remove StorageClass writes from the always-running controller and PersistentVolumeClaim list/watch from the node plugin.
- Apply UID-bound operator cleanup to reconcile identities left by rejected Job creation, interrupted Helm runs, or failed cleanup deletes. [Reconcile identity cleanup](docs/ceph-bridge-identities.md#reconcile-identity-cleanup)
- Document how to diagnose transient authorization failures in reconcile and mandatory preflight before retrying Helm. [Hook authorization failures](docs/ceph-bridge-identities.md#hook-authorization-failures)
- Document that a superseded advisory preflight Job can report a Secret access failure after a newer upgrade prunes its grants; advisory results stay nonblocking.
- Replace source-text test checks with the packaged chart's exact template bytes and the driver's resolved feature-gate defaults, including `localRWOAutoProtection`.

## v0.6.0-rc.4, unreleased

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

- Target OpenNebula7.4.x with the7.4 GoCA SDK, Go1.27.4, Kubernetes0.36.6 libraries, CSI1.13 and current storage sidecars.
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
