# Changelog

The current candidate admits OpenNebula 7.4.2 as an exact provider patch and keeps the OpenNebula 7.4.0 behavior, with no direct OpenNebula host actions. Admission is a runtime gate based on a source audit; 7.4.2 is not natively qualified. This integration grants no native acceptance or feature waiver; affected persistent growth/reattach, 7.4.2 native qualification and the 24-hour observation remain open.

## v0.6.0-rc.1.one.7.4.2, unreleased

First candidate for OpenNebula 7.4.2, built on the RC4 source. See the [7.4.2 candidate notes](docs/opennebula-742-candidate.md) for upstream evidence, behavior by provider patch and unresolved paths.

- Admit Ceph Publish after Node replacement, marker readback and release verification on OpenNebula 7.4.2 as well as 7.4.0. The gate is an exact allowlist and the existing proof checks are unchanged: 7.4.1, later patches, vendor suffixes, padded replies and failed version lookups stay denied before any attach is sent. RC4 denies these paths on a 7.4.2 provider, so rolling the controller back to RC4 there removes these repair paths.
- Keep the persistent growth prerequisite unchanged. `SYSTEM`/`SELF` growth and restoration growth are admitted on 7.4.2 by the existing 7.4.1+ rule and stay denied on 7.4.0. Add explicit 7.4.2 growth and denial regressions.
- Skip unchanged datastore and node observation status writes. Conditions keep their `lastTransitionTime` until their status changes. Recurring writes remain for node hotplug diagnosis, the observation ConfigMap, datastore validation age, running manual validation, missing benchmark datastores, steady running benchmarks and invalid auto benchmarks. The measured hplsvc etcd stalls remain a control-plane issue.
- Align chart version `0.6.0-rc.1.one.7.4.2`, appVersion and the default driver image tag `v0.6.0-rc.1.one.7.4.2`. Helm orders this version below rc.2 through rc.4, so activation must pin it exactly. The Go SDK pin and all other dependencies are unchanged.
- RC1 through RC4 artifacts and receipts remain frozen. Publication, native 7.4.2 verification and the repeated hplsvc observation remain separate gates. The Ceph-only hplzdev lab can verify single-writer recovery and persistent `NONE`-target growth and reattach. Positive persistent `SYSTEM`/`SELF` LVM growth and reattach needs an LVM-backed lab and stays open.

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
