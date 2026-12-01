# CephFS clone seeds and datastore authority

This note covers two provider safety fixes carried from the 7.4.2 RC1 review:
`cephfs-clone-seed-retained-on-denial` and
`ambiguous-inventory-datastore-authority`.

## Clone seeds

A CephFS volume clone (`CreateVolume` with a volume content source) reads from
a temporary snapshot of the source subvolume, called a seed. A snapshot
restore reads the user's snapshot directly and takes no seed.

### On-disk naming change for new attempts

New clone attempts name their seed in a reserved namespace:

```text
one-csi-seed-<40 hex characters>
```

The hex digest is SHA-256 over the exact clone identity: filesystem, source
subvolume group, source subvolume, effective target subvolume group and target
subvolume. CSI `CreateSnapshot`
names are always sanitized into `one-csi-snap-*`, so a user snapshot can never
occupy a seed name. A reserved seed belongs to exactly one clone request.

Nothing else changes on disk. Existing volume handles, snapshot handles, user
snapshot names and target subvolume names are unchanged. No existing object is
renamed, migrated or stamped with new metadata.

`CreateSnapshot` requires a valid Ceph creation time and encodes it in the
handle, including fractional seconds when Ceph provides them. Listing by source
returns stable name-only handles and reports observed creation time separately.
Quota is reported separately as size, with zero representing unknown quota.

Credentialed lookup by ID returns an empty result for a verified timestamp
mismatch, including a different whole second. A fractional handle requires
fractional readback when the whole seconds agree. Missing time or same-second
readback without fractions returns a verification error for that handle.
Handles carrying only whole seconds retain the whole-second comparison and
can supply the response time when Ceph has none. Lookup without credentials
reports the handle's time and unknown
quota. Legacy name-only handles and RC4 handles containing Go's zero-time value
use the Unix epoch as a compatibility placeholder when no time is available.

Deletion and restore apply the same timestamp comparison before acting on a
timestamped handle. A verified mismatch makes deletion treat the old snapshot as
absent and stops restore. A verification error blocks either operation.
Identity-only handles use the snapshot name. An unbounded
restore from an identity-only handle needs no snapshot info read. A capacity
limit still requires a verified snapshot quota before dispatch.

Same-second replacements remain ambiguous for handles carrying only whole
seconds. A create retry addresses the snapshot by name and cannot reconstruct
an unrecorded earlier handle if Ceph later loses timestamp precision. Ceph
delete and clone also address snapshots by name. A replacement outside the
driver can occur between readback and either command.
[Ceph snapshot info](https://github.com/ceph/ceph/blob/v19.2.3/src/pybind/mgr/volumes/fs/operations/versions/subvolume_v1.py#L743-L763)
[Ceph volume commands](https://github.com/ceph/ceph/blob/v19.2.3/src/pybind/mgr/volumes/module.py)

RC4 embedded a size read from the live source after taking the snapshot. If
the source grew before that read, RC4 could record a size larger than the
snapshot quota. An RC1 retry can return a different handle after a lost RC4
reply. Recovering the exact earlier handle requires a retained copy of it,
even when Ceph still reports the snapshot quota. Previously issued handles,
including RC4 handles that carry a quota, remain usable for lookup, restore and
deletion of the same snapshot.

The reserved namespace is private to the clone lifecycle: a CSI snapshot
handle naming a `one-csi-seed-*` snapshot is refused for restore, deletion and
listing. Existing snapshot handles, including any that name a legacy seed, keep
their previous restore and delete behavior.

### Legacy seeds are retained

Earlier releases named seeds `one-csi-snap-<target>-seed`. That name shares the
user snapshot namespace, and Ceph's snapshot create succeeds when the name
already exists. A legacy name therefore cannot prove that a snapshot is a seed.
The driver never creates, adopts, removes or starts a clone from a legacy seed
name. Legacy seeds left by earlier releases remain in place. Operators may
remove one manually only after confirming no clone references it and that it is
not a user snapshot.

### Clone protocol

The source handle's filesystem must match its datastore's current CephFS
filesystem, so reads, writes and cleanup address one filesystem. For each
destination the provider:

1. Checks inventory authority before reading the target.
2. Reads the target's clone status. If the target already exists, no seed is
   taken and no clone is dispatched. While Ceph reports the clone's source
   (pending or in progress), the source must be this request's source
   subvolume with the reserved seed, the legacy seed (a clone dispatched
   before upgrade), or, for a restore, the user snapshot. A pending or
   running clone that reports no source, or another source, stops the request
   with `ErrCloneConflict` and a logged diagnostic. A completed target can
   be returned only after a status read verifies its source during this request
   or Ceph acknowledges dispatch of the exact requested clone. `EEXIST` does
   not acknowledge dispatch.
3. Otherwise, for a volume clone, checks whether the reserved seed already
   exists, checks source and destination authority at the seed-create boundary,
   creates the seed. For a new clone or restore with a CSI capacity limit,
   Ceph must report a finite quota on the exact source snapshot, and both
   that quota and the requested target size must fit the limit. The driver
   rechecks destination authority after these reads and before dispatch.
   [CephFS snapshot information](https://docs.ceph.com/en/latest/cephfs/fs-volumes/#fetching-a-snapshot-s-information)
4. Rechecks the claim, backing datastores and completed target before quota
   growth. A retry grows an undersized target only when Ceph still reports
   the exact expected source and snapshot for that target. The driver reads
   the resulting quota back and checks both bounds of the CSI capacity range.

### Seed cleanup

The reserved seed is removed with a bounded, cancellation-independent context
(`cephFSSeedCleanupTimeout`) after a fresh source datastore admission check and
when no clone of the request can still read it:

- The driver observes a terminal status after Ceph acknowledges a dispatch
  from this seed or after Ceph identifies this exact source and seed in
  the target status. The same rule applies to interrupted readbacks.
- This attempt created the seed (it was absent just before), no clone outcome
  was observed, and a readback shows the target absent after Ceph answered.
  This covers denial, cancellation or rejection after seeding.

The seed is kept, and the error names it, when the clone may still be pending
or running, when a seed create was interrupted and its outcome is unknown, or
when the seed predates this attempt and no bound clone outcome was observed (an
earlier interrupted dispatch may still land). Source datastore holds also keep
the seed in place. The controller logs an observed seed it leaves in place when the clone
succeeds.
A failed Ceph command is settled three ways: it never started, Ceph answered
with an error (`Error E...`), or its reply was lost (caller cancellation, the
command deadline, a client-side `ETIMEDOUT`/`EINTR`/connection error, or no
Ceph answer). Only the first two prove the request did
not apply. Snapshot removal uses `--force` for idempotency. Ceph still
refuses to remove a snapshot with pending clones.

Absence checks require the Ceph CLI's `ENOENT` exit status and a diagnostic
naming the requested snapshot, subvolume, or snapshot's source subvolume as
appropriate to the command. Subvolume path lookup, removal, and clone status
use the manager's subvolume discovery. Snapshot info also identifies a missing
snapshot by name. The offline tests use these provider diagnostics. [Ceph CLI
exit status](https://github.com/ceph/ceph/blob/v19.2.3/src/ceph.in#L1208-L1228)
· [Ceph volume commands](https://github.com/ceph/ceph/blob/v19.2.3/src/pybind/mgr/volumes/fs/volume.py)
· [Subvolume discovery](https://github.com/ceph/ceph/blob/v19.2.3/src/pybind/mgr/volumes/fs/operations/versions/subvolume_base.py#L354-L359)
· [Snapshot info](https://github.com/ceph/ceph/blob/v19.2.3/src/pybind/mgr/volumes/fs/operations/versions/subvolume_v1.py#L759-L763)

### Known gaps

Two overlapping CreateVolume calls for the same clone can each observe the
reserved seed absent and both treat it as their own. The CSI external
provisioner normally serializes a claim, but closing this fully needs
coordination across controller replicas and is not part of this change.

A retry denied by a destination maintenance hold or skipped for capacity leaves
the earlier seed in place. Ceph can omit the source of a completed clone. If a
retry cannot verify lineage for that target, it fails and leaves the target
intact for operator review regardless of quota. A terminal status without a
verified source or acknowledged dispatch cannot authorize seed removal. Operators
should correlate the exact seed with the original clone attempt before
manual cleanup.

Clone sources resolve their datastore through the verified pool described
below. Existing-handle operations (publish, expand, delete, snapshot) keep
their previous datastore lookup.

## Datastore authority

Mutation admission, the cached eligibility filter and inventory topology reads
share `inventory/cache.ResolveDatastoreRecord`. A record is associated with an
OpenNebula datastore ID through its spec discovery ID, its observed status ID
and its controller-generated `ds-<id>` name. Exactly one associated record with
consistent identity is authoritative. Duplicate records and contradictory
identities are refused with `ErrAmbiguousDatastoreAuthority`, so a duplicate or
stale record cannot override a maintenance hold. Errors omit inventory object
names; controller logs carry them.

A legacy record with no spec ID but an observed status ID still resolves for
topology. It can hold a datastore but never grants authority on its own, so
strict mode keeps treating that ID as having no record.

The record identity also includes the provider ID its topology projection
observed (`status.opennebula.id`). Datastore zero is an explicit ID. Older
inventory writers omitted it from otherwise populated provider status, which
still identifies datastore zero.

Provisioning, cloning and both mandatory preflight checks use the same raw
datastore resolver. It verifies the selected row before using its state,
capacity, drivers or Ceph/CephFS template attributes. Capacity reporting,
advisory preflight and node recovery keep their established resolution.

Provider pool reads refuse the pool when a row's raw ID is missing or
malformed, since such a row could be any datastore. A row listing several IDs
is refused when any of them is requested, or when it is named `default` and the
alias is requested. Each raw ID claim counts when checking for duplicate
identities. A row whose repeated names include `default` is refused when that
alias is requested.
Duplicate system datastore IDs are never treated as compatible, so pool row
order cannot decide topology compatibility. A requested ID or alias matching more than
one pool row is refused. These identity conflicts surface as `Unavailable`
from `CreateVolume`, with no provider mutation.
