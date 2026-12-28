# Decisions

## Ceph retention and publish diagnostics

- AI excluded one `Unused=False` report from capacity checks because it describes Pod references. Live Pod, binding, history, device, ownership and capacity proofs remain mandatory. Conflicting or duplicate conditions still block retention.
- AI kept provider ownership conflicts visible and preserved the existing single pre-mutation placement retry. A later annotation change still returns `Unavailable`. Handler metrics use the final disk publish result, including the retry if one ran.

## Node inventory reads

- AI chose an ID-bounded extended pool read for routine node inventory. Full VM history remains available to CSI attachment and placement checks. A single observed VM must match the identity from the current tick's short pool.
- AI limited concurrency to provider reads and XML decoding. Serial publication checks live Node and inventory identities, tolerates unrelated metadata edits and rejects replacement or remapping. A transient timeout preserves previous evidence. A contradiction invalidates owned topology.

## CephFS client diagnostics

- AI retained explicit kernel selection and the existing FUSE permission behavior. A per-client opt-in sampler limits the exact group lookup diagnostic while preserving unrelated stderr. A disconnected probe remains a separate recovery signal.

## Post-rc.7 stats and telemetry

- AI chose in-flight sharing by node server, volume ID and exact path. Each caller can cancel independently. A canceled worker holds its slot until the underlying syscall returns. Reusing completed results could conceal a changed bind.
- AI separated handler observations from terminal gRPC counters and histograms. Relabeling both in place would count the same RPC twice. Consumers using snake-case labels must switch to the handler series.

## Exact OpenNebula release compatibility

- HUMAN: Retain CSI and Helm release versions and use provider-qualified discovery references for exact OpenNebula patches. Treat 7.4.2 as a new validation target.
- AI: Bind the compatibility record to approved publication readback and reuse the full native contract for stable. See the [release compatibility policy](docs/release-compatibility.md).
- AI: Following the release coordinator's brief, new candidates name their exact OpenNebula target in the CSI tag, as in `v0.6.0-rc.1.one.7.4.2`. Legacy `-rc.N` candidates stay valid and stable keeps its plain `vX.Y.Z` name.
- AI: Share one strict tag parser between the candidate guard and the record helper, so a candidate the guard publishes can always be recorded. This also stops the guard accepting `-rc.0` and leading zeros, which no published candidate uses.
- AI: Enforce the candidate target in native receipt validation itself, because qualification and promotion do not run the record helper. Reject a candidate `chartVersion` that cannot be parsed, since its target cannot be checked.
- AI: Keep discovery references in the form `<OpenNebula patch>-csi.<CSI version>` without the tag suffix, so `v0.6.0-rc.1.one.7.4.2` is `7.4.2-csi.0.6.0-rc.1`.

## OpenNebula 7.4.2 candidate safety fixes

- HUMAN: Allow a protected workflow at a separate commit to qualify the existing OpenNebula 7.4.2 RC1 artifacts. Keep the release tag, source and published digest identities fixed. Stable publication remains gated.
- HUMAN: For oversized RC1 qualification payloads, accept a compact attestation after independent review of the complete native evidence in operator custody.
- AI chose a reserved namespace for new CephFS clone seeds. Retain ambiguous legacy snapshots without moving or deleting them.
- AI retained observed Ceph attachment identity through a static PV rebind until image-wide evidence proves release.
- AI required exact VM and disk identity when checking resize completion before updating verified capacity.

## 2026-09-09, CephFS recovery

- HUMAN: Keep AMD's shared CephFS PVC and `/data/tmp`; do not migrate temp storage to `emptyDir`.
- HUMAN: Drain the affected Frauditor global-search worker before replacing CSI on `hplbravoxla02`.
- HUMAN: Release the validated fix as v0.5.28.
- AI: Preserve existing CSI response contracts and v0.5.27 session files. Use kubelet's adjacent `vol_data.json` and mountinfo identities to establish ownership.
- AI: Use foreground FUSE clients so startup cancellation can terminate the client and the driver can reap and report exits. Application containers retaining old mount namespaces need storage liveness probes or a controlled restart.
- AI: Keep chart publication separate from the Bravo canary until wildcard consumers are held on their existing version.
- HUMAN: Use hplmon as the test cluster because hplcsi is retired. Use subagent reviews; skip Claude and Oracle.
- AI: Limit hplmon validation to an immutable node canary and newly created test volumes. Preserve its controller and StorageClasses while its failed Helm release is held.

## 2026-09-10, filesystem expansion and v0.5.29

- HUMAN: Proceed with remediation, release v0.5.29, and upgrade all configured clusters after approximately 12 or more hours of the prior observation window. This authorizes advancing the release; it does not establish a completed 24-hour observation.
- AI: Reuse Kubernetes mount-utils filesystem geometry checks and require full outer device capacity. Preserve CephFS recovery behavior and existing PVC identities.
- AI: Use hplmon for release-candidate validation, then upgrade Bravo, hpldb, and hplsvc with controlled node replacements and consumer checks.

## 2026-09-10, release review follow-up

- HUMAN: Fix all seven follow-up findings, including the previously deferred corrections. The review phase changes source only; the outer executor owns validation gates, native checks, publication and rollout.
- AI: Remove metadata-attached automatic detach until a node/controller no-mount handoff exists. Require positive typed attachment-absence evidence for direct attachment.
- AI: Use the terminal local-device report as the sole durable authority for runtime-attachment repair. Retain its episode token and derive repair guards from fresh reads, eliminating the second repair-marker write.
- AI: Use independent per-node snapshot workers with two-second API deadlines and five delayed retries per version. Keep per-volume history write ordering outside the cache lock.
- AI: Treat existing benchmark resources for the current run generation as durable admission evidence after restart.
- HUMAN: Fix all four subsequent review findings. Use a per-node annotation token for diagnostic snapshot ordering, retain uncertain provider attempts, distinguish legacy marker persistence from derived report evidence, and preserve ownership checks while excluding unrelated foreign CSI mounts.
- HUMAN: Raw-block NodePublish must enforce the existing recovery authority protocol for new and already-bound targets. Block NodeStage may remain a no-format, no-mount operation; block expansion is unchanged. The root executor owns the active Oracle review and final native validation.


## OpenNebula7.4 candidate boundary

The first0.6.0 RC carries safety and dependency changes together. XML-RPC, CSI identities, CRDs, handles, maintenance keys and persisted holds remain compatible. New disk snapshots and detached growth fail closed; CephFS remains independent. Stable promotion reuses the qualified image digest and RC binary VendorVersion. Inventory request batching and status-write reduction follow recovery in a separate branch. Native provider tests and24h observation per cluster are release gates, not claims established by offline fixtures. See docs/opennebula-74-upgrade.md.

## 2026-11-12, local lint toolchain

- AI: Pin golangci-lint to 2.15.0 for Go 1.27 analysis. Default Makefile tools use versioned binaries under `bin/`, with Helm 3.21.4 built for the host platform. Explicit `HELM` and `GOLANGCI_LINT` overrides remain supported; local commands no longer select system Helm automatically.

## 2026-11-13, RC2 Ceph bridge identity and failed hook retention

- HUMAN: Existing authorization covers a live rollout to hpldb only. The user will request a review after its completed 24-hour observation before considering hplsvc; later clusters remain gated. This record does not claim completed native qualification or authorize progression to another cluster.
- AI: Configure reviewed, versioned endpoint-to-host bindings through `driver.cephBridgeIdentities` and `ONE_CSI_CEPH_BRIDGE_IDENTITIES`. Bind each datastore to the deterministic non-secret `CephBridgeConfigFingerprint`; bridge or monitor order, host ID or exact name drift invalidates authorization.
- AI: Fetch fresh provider observations for every prerequisite check and require every configured bridge to resolve uniquely to a currently Monitored registered host. The upstream host-filter failure path can select the original list, so one healthy endpoint cannot excuse an unknown or disabled member. This verifies identity and registered-host eligibility, not Ceph authentication or allocation permissions.
- AI: Treat bindings as durable operator inventory without a renewal TTL. Do not infer identity through DNS or SSH in the service. IP reassignment outside OpenNebula remains the operator's inventory responsibility.
- AI: Scope preflight and reconciliation Jobs, bootstrap RBAC and reconciliation input ConfigMaps to the release revision. Retain failed Jobs and their inputs across later revisions, preserve finite deadlines and existing hook order, and do not replay a failed revision.
- AI: Prepare v0.6.0-rc.2 as a new immutable candidate. Preserve RC1 artifacts and receipts. Local protocol, chart and lifecycle fixtures are offline evidence; publication, production bindings, native lifecycle qualification and ordered cluster observations remain separate gates owned by the root operator.

## 2026-11-13, RC2 review corrections

- AI: Preserve BRIDGE_LIST exactly at provider extraction so fingerprinting and prerequisite checks reject unsupported whitespace across runtime, preflight and inventory. Only Bash default IFS separators may be normalized by tokenization.
- AI: Check selected datastore prerequisites and authorization before writing clone identity metadata on either a new source or an existing retry target. Retain ownership, durable origin, capacity checks and idempotent normalization. Synthetic XML-RPC regressions cover denied writes and successful normalization; native acceptance remains outside this review phase.

## 2026-11-13, provider growth metadata prerequisite

- HUMAN: Require 7.4.1+ and prepare the provider upgrade. Provider package installation, host remotes synchronization and service restarts remain a separate operational review. Existing hpldb-only authorization and the required review after its completed 24-hour observation remain unchanged.
- AI: Gate real persistent disk growth, including restoration growth, on fresh provider identity and canonical version observations. Persistent SYSTEM/SELF transfer targets require 7.4.1 or a later canonical patch within 7.4. Unknown persistence, clone mode, transfer target or provider version cannot authorize growth.
- AI: Preserve basic 7.4.0 Probe/readiness and already-satisfied retries. A positively identified persistent NONE target may grow on canonical 7.4.0 because upstream updates its image size on growth completion. Do not infer safety from a datastore display name or apply a persistent attach SIZE override.
- AI: Keep terminal-state, capacity, attachment identity and detach protections unchanged. This guard does not repair existing expanded volumes, qualify native lifecycle cases or start the 24-hour observation. Preserve published RC2 and the separately reviewed node completion correction.

## 2026-11-13, current 7.4.0 target supersedes upgrade preparation

- HUMAN: "do not perform any action on OpenNebula hosts directly. We're on 7.4.0 so maintain work with that." This supersedes the earlier HUMAN choice to require 7.4.1+ and prepare a provider upgrade. Preserve that earlier entry as historical context; provider upgrade preparation is no longer the current direction.
- AI: Keep basic 7.4.0 support, Probe/readiness, already-satisfied retries and positively identified NONE-target growth. Retain the operation-specific denial of known-unsafe persistent SYSTEM/SELF growth pending a qualified 7.4.0 API-only path. Do not raise the global provider minimum or infer approval for a feature waiver.
- AI: Keep work implementation-only, with no direct host actions or assumed backend upgrade. This restriction does not establish positive affected-LVM expansion/reattach qualification on 7.4.0, complete native acceptance or start the 24-hour observation.

## 2026-11-13, publish restoration prerequisite propagation

- HUMAN: Approve the controller error mapping and CSI regressions beyond the original nine-file scope, plus correction of the growth-phase documentation guarantee. Keep OpenNebula 7.4.0 as the target and preserve the prohibition on direct host and native actions.
- AI: Map restoration prerequisite denials to actionable FailedPrecondition at the shared controller boundary for already-attached, queue-completed, post-attach and same-node sticky publish paths. Preserve cancellation and deadline classification and Internal for other restoration failures.
- AI: Limit the compatibility guard's mutation guarantee to disk growth and capacity metadata. Publish may already have attached or detached a sticky attachment before the guard runs; no new lifecycle containment is introduced. Native affected-growth/reattach qualification and the 24-hour observation remain open.

## 2026-11-13, growth observation context precedence

- AI: Check the operation context immediately after each fresh VM, image and version observation. Cancellation and deadline expiry take precedence over either successful replies or prerequisite denials, preserving their error identity for all controller restoration consumers. Synthetic transport regressions cover interrupted observations during expansion and restoration without growth or capacity metadata mutations. OpenNebula 7.4.0 remains the target; native qualification and the 24-hour observation remain open.

## 2026-11-13, queued embedded restoration context errors

- AI: Retain cancellation and deadline error identity through both direct restoration and AttachVolume's embedded restoration. Convert context errors to CSI status only after queue dispatch can classify its active timeout. Preserve prerequisite, capacity, conflict and unknown-error mappings without changing attachment policy or success bookkeeping. Synthetic transport regressions exercise real attach/restoration observations with a still-connected CSI caller; they do not establish native acceptance or start the 24-hour observation.

## 2026-11-13, node expansion dependency contract correction

- AI: Replace the earlier mount-utils geometry assumption with the [node expansion verification contract](docs/node-expansion.md#verification-contract) for the pinned dependency, including RPC cancellation through command execution and retry waits. Preserve the earlier decision as history; its geometry claim does not describe this dependency. Provider capacity, attachment identity and reattach policies remain unchanged.
- AI: Keep this source correction separate from immutable RC2 artifacts. Offline fixtures and tests do not complete native expansion, ordinary reattach qualification or the 24-hour observation. Existing hpldb-only authorization and the required later review remain unchanged.

## 2026-11-13, node expansion mount binding correction

- HUMAN: Apply the functional mount/device binding correction in the source pipeline. OpenNebula 7.4.0 remains the target; this round authorizes no direct OpenNebula host actions or provider, package, service, GitOps or upgrade changes.
- AI: Resolve published and supplied staging bindings together, compare OS backing and mounted-filesystem identities rather than path strings, and retain that identity through device-capacity waits and reads. Remove the staging-resolution fallback and its unused helper. Unknown or changed identity rejects before filesystem resize. Keep exact requested capacity, mount-utils convergence, fatal statfs availability errors and cancellation behavior.
- AI: Preserve the original expansion regressions and add executable binding, command-boundary and local ext4 image RPC checks. Local image checks use a synthetic mount table and do not qualify native mounted volumes. Copilot's monthly-quota HTTP 402 remains a failed external check under the standing exception, not a source fix or clean pass.

## 2026-11-13, Btrfs mounted-device association and attribution correction

- HUMAN: OpenNebula 7.4.0 remains the target, with no direct OpenNebula host actions. The user authorized implementation work; this does not authorize provider, package, service, GitOps or upgrade actions.
- AI: Correct the attribution in the earlier mount binding entry. The functional binding design came from AI Oracle/root source review, not a specific human technical choice. Preserve the earlier entry as history; its HUMAN line records implementation authorization and operating constraints.
- AI: Use read-only Linux FS_INFO on the mounted directory and kernel sysfs block membership to associate Btrfs with the measured device. Require one device, maximum device ID 1 and exactly one block-class sysfs member with matching canonical major/minor. The default mount-utils Btrfs resize command targets device ID 1; ambiguous layouts cannot authorize that command. This is an identity proof rule, not a user feature waiver.
- AI: Pin FSID and mounted st_dev for the request as well as the backing device, reobserving after capacity reads and waits before resize. Unknown, malformed, failed or canceled observations fail closed. Add no cache, external binary, image dependency or mount configuration.
- AI: Positive mounted Btrfs records in local tests are kernel/sysfs boundary fixtures. Actual ioctl rejection and local ext4 tool checks do not qualify mounted Btrfs, provider lifecycle, deployment or release. Native qualification and the 24-hour observation remain held.

## 2026-11-13, Btrfs admission review correction

- AI: Root source review confirmed that source-kind shortcuts could bypass Btrfs association. Check every observed Btrfs target before those shortcuts and require a block-device source. Regular-file or character-device aliases fail before capacity commands, format probes or resize. Preserve regular-image behavior for other filesystem tests and valid block aliases.
- AI: This Linux admission correction does not change the pre-existing non-Linux success shortcut. That unsupported-platform/test-convenience behavior remains deferred outside this plan; do not claim cross-platform fail-closed behavior or native Btrfs acceptance.

## 2026-11-13, real mounted-filesystem source admission

- AI: Root reproduced the same source-kind bypass for XFS after the Btrfs-only correction. Apply block-source admission to every nonempty observed mount type before regular-file or character-device shortcuts. Real file-backed mounts expose loop block devices; blank mount types remain an explicit synthetic local-image contract. Preserve the Btrfs association witness and ext4/XFS device checks.
- AI: Keep the earlier Btrfs tests and receipts, add full-handler ext3/ext4/XFS/Btrfs regressions, and rerun root's unchanged XFS overlay. This is the final scoped review revision, with no new filesystem feature, provider policy or non-Linux shortcut change. No native qualification is claimed.

## 2026-11-13, binding checks across filesystem commands

- AI: The pre-Resize observation cannot authorize a later filesystem command because mount-utils first awaits a format probe. Check the pinned published/staging association and exact captured source at child execution, after the resizer and after statfs. Keep checks synchronous and local to the RPC; preserve binding failures across mount-utils error formatting and give cancellation precedence after each observation.
- AI: Exercise actual pinned mount-utils with block-source and kernel-boundary fixtures for ext3/ext4/XFS/Btrfs across probing, command construction, resize and statfs. Valid aliases and successful no-ops retain requested capacity. These fixtures do not qualify mounted Btrfs or native OpenNebula 7.4.0 expansion; provider, rollout and 24-hour gates remain held.

## 2026-11-13, reviewed source integration

- AI: Combine reviewed provider source PR7 at 2eb6e4a and node source PR8 at 641d317 through ordinary local merges. Resolve only the three overlapping documentation files by retaining both contracts and their decision history. All code, test and Helm blobs remain exact component versions.
- AI: Preserve the current HUMAN 7.4.0/no-direct-host instruction and the superseded status of earlier upgrade preparation. This source integration neither changes the operation-specific growth prerequisite nor grants a native acceptance or feature waiver. Native qualification and the 24-hour observation remain open.

## 2026-11-13, node expansion deadline fixture synchronization

- AI: Capture the actual operation context at the first capacity command and await its cancellation before injecting the deadline observation error. Waiting for the caller context alone does not synchronize child cancellation. Retain all filesystem formats, command boundaries, deadline status and mutation assertions; production context handling is unchanged.
- AI: Preserve the independent Plan007 runtime failure receipt alongside the corrected fixture results. Local validation does not qualify native expansion or reattach, waive acceptance, or start the 24-hour observation. The current OpenNebula 7.4.0/no-direct-host instruction remains in force.

## 2026-11-13, RC3 qualification metadata

- HUMAN: Proceed with validation for hpldb. OpenNebula 7.4.0 remains the target, with no direct OpenNebula host actions and no hplsvc/bravo activation.
- AI: Prepare the unused v0.6.0-rc.3 candidate by aligning chart version, appVersion and the default driver image tag. Package the reviewed merged source without changing code, dependencies, runtime configuration or Helm behavior beyond those version defaults. Preserve all earlier candidate artifacts and receipts.
- AI: Bind later build metadata to the exact frozen source commit and tree. Local packaging checks do not claim publication, deployment or native acceptance. Protected publication, artifact freeze, reviewed hpldb-only GitOps and fresh node UID approvals remain later gates; affected LVM growth/reattach and the 24-hour observation remain open, with no feature waiver.

## 2026-11-17, RC4 attachment recovery corrections

- HUMAN: Include the approved attachment safety, repair evidence and read-only diagnostics corrections in RC4, retaining the v0.5.x integration target and frozen RC3 ancestry.
- AI: Centralize physical-detach authority, bind cleanup grace to PV/VA identities, condition stale-VA deletion on fresh provider absence, and require successful detach readback. Diagnostics use in-memory projections without running maintenance operations or persisting bootstrap history.
- AI: Bound orphan cleanup to the owned PV identity lifetime. Public DeleteVolume must refuse retained or unknown provider ownership until ordinary deletion can establish absence. Local behavioral and XML-RPC tests do not grant publication or native acceptance.

## 2026-11-18, Ceph Publish after Node replacement scope

This entry records the scope of the separate Publish path in [Publish after Node replacement](docs/ceph-same-node-recovery.md#publish-after-node-replacement). Same-node automatic retention remains a distinct, zero-provider-write behavior.

- HUMAN: Approve an exact single-writer Ceph optional versioned pending-attempt and selected-disk marker for Publish after same-name replacement-Node (Orca reply msg_750782a24271).
- HUMAN: Extend the pending-attempt record to a verified replacement VM, limited to the exact original-release-to-current-target case. This is not generic placement or adoption (msg_8cd11bd9f8dd).
- HUMAN: Approve the bounded prepared-to-dispatch phase and the ordinary abandoned-disk cleanup transitions (msg_34c0b2d485bf).
- HUMAN: Approve a fresh per-contender transition ID in the phase-advance conditional update (msg_149d8c382cdf).
- HUMAN: Approve retaining verified detach completion in the existing pending record until the original deleting VolumeAttachment is gone. The CSI reply replays against that proof with no second provider mutation, and the record retires only after authoritative VolumeAttachment retirement (msg_aa5b294bd7d2).
- AI: Coordinator/standing-authority correctness safeguard, not an explicit HUMAN approval of a new local workflow (round 72, msg_705e81691e5e). For existing operator-granted local Publish placement, the existing-record handoff separates exact admitted physical movement from independently proven consumption of the exact grant. Revocation, a missing grant, changed identity or uncertain writes confer no ownership. It adds no second attach, new object, permission or live action, and existing local maintenance and grant checks are preserved.
- AI: The scope adds no generic adoption, scheduling, provider privilege or live authorization. If later review finds unrelated scope, narrow it rather than treating it as approved.

## 2026-11-23, OpenNebula 7.4.2 candidate

Evidence, behavior by provider patch and unresolved paths are in the [7.4.2 candidate notes](docs/opennebula-742-candidate.md).

- HUMAN: Relayed through the Orca coordinator (task_4385f4123b8b). Build the first OpenNebula 7.4.2 candidate on the published RC4 source at 600b862. Keep 7.4.0 safety and fail-closed handling of unknown versions, and admit 7.4.2 paths only with evidence and positive and negative regressions. Native proof is collected separately. The recorded etcd WAL stalls are a control-plane issue and authorize no infrastructure or lease tuning change. No publication, push, cluster mutation, live credentialed read or direct OpenNebula host action.
- HUMAN: Relayed through the Orca coordinator (msg_fe641ffa6238). Use exactly `v0.6.0-rc.1.one.7.4.2` with chart `0.6.0-rc.1.one.7.4.2` and the matching image tag. Existing Helm RC ranges order it below rc.2 through rc.4, so activation must pin exactly. The release-custody change owns the candidate tag guard and native receipt target enforcement.
- AI: Admit Ceph replacement attach, marker readback and release verification on an exact allowlist of 7.4.0 and 7.4.2, with the existing proof checks unchanged. The comparison is literal. 7.4.1 has no audited deployment and stays denied, as do later patches, vendor suffixes and padded replies. The public 7.4 branch that reports 7.4.2 keeps the attach, image-state and Ceph driver sources byte-identical to 7.4.0.
- AI: Leave the persistent growth prerequisite unchanged. It depends on fix #7427, which later patches retain, so it continues to accept any canonical 7.4 patch from 1 upward rather than an exact list. Add explicit 7.4.2 regressions. The two rules differ deliberately.
- HUMAN: Relayed through the Orca coordinator (msg_11b95737f99b). Keep both runtime decisions above. The 7.4.2 path has public upstream source evidence and still requires native verification. "Admitted" describes the runtime gate. The Ceph-only hplzdev lab can exercise single-writer recovery and persistent `NONE`-target growth and reattach. Positive persistent `SYSTEM`/`SELF` LVM growth and reattach needs an LVM-backed lab and stays open.
- AI: Keep the GoCA pin at the 7.4.1 tag commit. No public 7.4.2 tag exists, and the SDK tree is identical at the public 7.4 branch head. The provider preflight check accepts any trimmed `7.4.` prefix. CSI `Probe` returns `Ready` independently.
- AI: The 7.4.2 Enterprise source is not public. Treat the public branch and release notes as the available evidence, record the fourteen fixes without a public commit as unverified, and leave native behavior to hplzdev proof. This grants no native acceptance or feature waiver.
- AI: Limit the inventory change to unchanged observation status writes. Keep refreshing the operator-visible hotplug diagnosis and observation ConfigMap. See [inventory status writes](docs/opennebula-742-candidate.md#inventory-status-writes).

## 2026-11-23, chart and StorageClass lifecycle review fixes

- HUMAN: Resolve the inherited `preflight-secret-namespace-scope`, `storageclass-creation-before-helm` and `storageclass-delete-preconditions` findings and the two test-oracle warnings from RC4 `600b8621818fec0c0f812a7e006ac70c86db7858`. No live reads or mutations, GitOps changes, version pins, publication or unrelated chart options.
- HUMAN approved automatic cleanup for mandatory namespaced Secret grants and release ownership for advisory grants. The release worker owns reconcile hook image pinning. The existing StorageClass delete diagnostics remain the contract for operators.
- HUMAN approved requiring every referenced Secret namespace to exist when Helm applies advisory Roles and RoleBindings. The advisory Job's check outcome remains nonblocking by default. Helm can log and skip upgrade prune errors under ordinary release ownership. Grants left after pruning use the scoped cleanup procedure.
- HUMAN approved operator cleanup for legacy, leftover, and restored grants. The coordinator checks current and pending release manifests, hooks, and rollback targets before selecting candidates. The coordinator verifies the objects' release ownership and the absence of active preflight consumers, preserves failed-job evidence, and obtains explicit authorization for individual deletions using the observed UID. Publication and unaffected clusters are independent. [Preflight grant cleanup](docs/ceph-bridge-identities.md#preflight-grant-cleanup)
- HUMAN requires review of the exact rollback or re-upgrade target's manifest and hooks. An affected pre-fix advisory rollback can restore ordinary cluster-wide Secret grants, and a GitOps re-upgrade to an affected mandatory chart can rerun the old hooks. A target that restores broader grants requires separate authorization and fresh grant readback. Any restored grant is subject to the same cleanup eligibility checks. The current mandatory configuration and any existing exact-target rollback approval retain their original scopes. [Rollback and re-upgrade](docs/ceph-bridge-identities.md#rollback-and-re-upgrade)
- AI applied the existing revision names and weights and set `before-hook-creation,hook-succeeded` for mandatory Roles and RoleBindings. An interruption or API error can leave grants behind. Grant inputs must be pairs of nonempty strings after trimming. The Job retains its existing argument formatting.
- AI limits missing-class deferral to the hook through `--storageclass-reconcile-create-missing=false` in the rendered Job. The CLI flag still defaults to true. The Go option `DeferMissingToHelm` defaults to false, so callers that omit it create missing classes. Helm creates a missing class whether it is newly added or was in the previous release.
- AI coordinator approved auditing pending chart StorageClasses during mandatory preflight on install and upgrade. Helm remains responsible for creating missing classes.
- AI reuses the ordinary StorageClass renderer to put the pending objects in the mandatory Job's environment. Both the local binding and CephFS kernel checks use one census in which live classes take precedence by name. Malformed input fails preflight.
- AI escapes dollar signs in pending StorageClass data so kubelet delivers it literally. The mandatory hook passes `--preflight-require-pending-storageclasses` with both the default image and an override. Older binaries reject the flag, and supported binaries reject missing or malformed input. Root owns verification of the published image.
- AI coordinator kept the RC4 warning when `cephfsKernelMounts` is disabled. The RC1 change restores upgrade coverage and preserves the existing release verdict when the runtime prerequisites pass.
- AI coordinator approved keeping the preflight feasibility selector independent of provisioning defaults. The live and pending StorageClass audit uses the driver's defaults and per-class selectors. Mandatory preflight with the `fail` policy may now reject previously misclassified local `Immediate` classes.
- AI coordinator approved using the controller's three datastore overrides for the mandatory StorageClass census when supplied as independent literals or ConfigMap or Secret key references. The feasibility check keeps the shared driver settings. Mandatory preflight fails the relevant check for unresolved datastores or unsupported effective selection policies.
- AI coordinator requires the same rendered image reference or matching valid SHA-256 digests for the controller and mandatory preflight so image-provided datastore defaults agree. The coordinator verifies the published controller and preflight artifact identity for hplzdev.
- AI coordinator kept reconcile before mandatory preflight and accepted that any mandatory check failure can leave a recreated StorageClass in place. Pre-mutation validation of prospective StorageClass specs is a separate future change and must preserve the live census.
- AI: Treat every delete error as stopping recreation, including NotFound. When the verified object vanishes concurrently, its new state is unknown, so the hook fails and leaves the next upgrade to observe a missing class that Helm creates. A live object without a UID or resourceVersion is refused rather than deleted unconditionally.
- AI blocks adoption and deletion of already terminating StorageClasses in both reconcile entry points. Classes that qualify for an unchanged or skipped result retain that result.
- AI requires a fresh `NotFound` after an accepted StorageClass delete before recreation. A pending deletion, replacement UID, or readback error blocks both reconcile entry points.
- HUMAN approved blocking StorageClass adoption for foreign or partial ownership. An exact-match legacy class is eligible when CSI ownership and hash annotations are absent and Helm ownership is absent or exact. Recreation also requires absent or exact Helm ownership. The manager label and both Helm release annotations establish the Helm claim. The hook payload carries the actual Helm namespace alongside the CSI namespace. Older payloads that omit the Helm namespace can authorize CSI-only reconciliation, and any live Helm ownership metadata blocks adoption or recreation. Creation and recreation from such a payload omit Helm ownership metadata. The `skip` policy leaves ineligible classes untouched.
- AI uses the ordinary Helm StorageClass manifests and their applied hashes as the oracle for the hook payload and Go hashing. The prior-state fixture comes from its own Helm render. The unit fixtures use fixed hashes captured from the chart.
- AI applies the same Helm ownership check to the desired StorageClass before creation, adoption, or deletion for recreation. The chart stamps the reserved manager label and release annotations into the reconcile payload from the actual Helm release. Conflicting claims in manually supplied payloads fail reconciliation without changing the live class.
- AI blocks recreation of a Helm-owned StorageClass unless the replacement carries the identical Helm manager label and release annotations, so a manual payload cannot strip Helm ownership through delete and recreate. The chart-rendered hook payload always carries that claim.
- AI accepts, under the approved ordinary Helm management of advisory grants, that an advisory preflight Job superseded by a newer upgrade before its Secret reads can report an access failure. Advisory results are nonblocking; mandatory preflight is unaffected.
- HUMAN requested (Orca msg_f789e6fc38fe, msg_899eeb8fdb4a) removing the controller's StorageClass write grant, giving the reconcile hook a dedicated least-privilege identity present before the pre-upgrade Job, and removing node plugin PVC list/watch. AI audited every in-repo Kubernetes call: only `storageclass_reconcile.go` writes StorageClasses (controller, inventory, preflight and operator commands only list), and driver/node code reads PVCs only by namespace/name GET (the only PVC list is the inventory controller under its own ServiceAccount). AI rendered the identity as revision-named `pre-upgrade` hooks with `before-hook-creation,hook-succeeded` (SA, ClusterRole, Role at -20; bindings at -15; Job at -10), scoped get/update/delete to configured class names, kept create unscoped as Kubernetes requires, and scoped ConfigMap get to the revision's input. Callers outside this repository that relied on the controller ServiceAccount writing StorageClasses are not known; report one before restoring access.
- AI extends the approved UID-bound cleanup procedure to leftover reconcile identity objects. A rejected Job create, interrupted Helm run, or failed cleanup delete can retain write grants. Cleanup requires ownership and release-state checks and confirmation that no active Job or Pod uses the ServiceAccount. [Reconcile identity cleanup](docs/ceph-bridge-identities.md#reconcile-identity-cleanup)
- AI coordinator accepted a hook failure if an API server has yet to observe a newly created binding. Keep the existing hook sequence and permissions. Diagnose the failed Job or Pod before retrying with a new Helm revision. A reconcile input denial stops before StorageClass writes. A later mandatory preflight Secret denial blocks the release after reconcile may already have written changes. [Hook authorization failures](docs/ceph-bridge-identities.md#hook-authorization-failures)
- HUMAN kept the distinct StorageClass delete diagnostics (`simplify-reconcile-delete-errors` declined); every branch stops before recreation.

AI recorded the following findings inherited from RC4 `600b8621818fec0c0f812a7e006ac70c86db7858`. They are deferred to root for triage, with chart packaging and qualification digest work assigned to the release worker. These dispositions describe the chart worker's scope on the RC4 base. The integrated candidate assesses them separately, including relevant fixes from the parallel provider and release work.

- `admission-webhook-cross-namespace-placement-disclosure` at `pkg/csi/driver/webhook_server.go:45` and `pkg/csi/driver/admission_webhook.go:140,186,230,247,350`. The admission response can disclose placement information across namespaces.
- `qualification-release-exports-raw-cluster-readback` at `hack/upgrade_evidence.py:347-384,276`, `.github/workflows/native-qualification.yaml:36` and `.github/workflows/promote-csi.yaml:81`. Qualification and promotion artifacts can expose raw cluster readback.
- `stale-cleanup-snapshot-erases-live-storage-authority` at `pkg/csi/driver/attachment_reconciler.go:119-158,483,497,504,529,561`. Cleanup can erase live storage protection records based on stale state.
- `benchmark-admission-accepts-confirmed-wrong-device` at `pkg/inventory/controller/controller.go:2168,2174` and `pkg/csi/driver/local_device_recovery.go:296,309`. Benchmark admission can accept confirmation for the wrong device.
- `promotion-can-package-untracked-templates` at `hack/promote_chart.py:63,71,152,161`. The release worker owns the fix for untracked templates entering a promoted chart archive.
- `clone-missing-origin-matches-image-zero` at `pkg/csi/opennebula/clone_identity.go:43,46,56,68,89,96`, `pkg/csi/opennebula/persistentdisk.go:365,1830`, and `pkg/csi/driver/controllerserver.go:396`. Missing clone origin can match image ID zero.
- `manual-reprobe-accepts-replacement-pvc-grant` at `pkg/csi/driver/operator_commands.go:752,789` and `pkg/csi/driver/runtime_k8s.go:607`. Manual reprobe can accept a replacement PVC's grant for the existing volume.
- `staging-dispatch-publishes-before-missing-lab-prerequisites` at `.github/workflows/staging-release-validation.yaml`, `.github/workflows/staging-cephfs-validation.yaml:83`, `hack/validate-release-lab.sh:13,59,109`, and `hack/validate-staging-cephfs.sh:19`. Staging dispatch can publish an image before detecting missing lab prerequisites.
- `system-datastore-zero-dropped-from-topology` at `pkg/inventory/controller/controller.go:656,686,780`, `pkg/inventory/apis/storageprovider/v1alpha1/types.go:276`, `pkg/csi/driver/topology.go:17,41,72`, `pkg/csi/driver/manual_node_targeting.go:302,335`, and `pkg/csi/driver/admission_webhook.go:423`. Topology and placement paths can drop valid system datastore ID zero.
- `ci-fixture-sanity-command-always-skips` at `.github/workflows/ci.yaml:46` and `pkg/csi/driver/fixture_sanity_test.go:23`. The CI invocation skips its fixture sanity test.
- `inventory-authority-first-match-bypasses-maintenance` at `pkg/inventory/cache/cache.go:99,147`, `pkg/csi/driver/runtime_k8s.go:726`, `pkg/csi/opennebula/persistentdisk.go:131,400,449`, and `pkg/csi/opennebula/cephfs.go:112,286`. First-match inventory authority can bypass maintenance restrictions.
- `qualification-accepts-incomplete-image-digest` at `hack/upgrade_evidence.py:122,174` and `hack/supervise_rollout.py:163`. Qualification can accept an incomplete image digest. Deferred to the release worker.
- `qualification-accepts-missing-node-container` at `hack/upgrade_evidence.py:79,159` and `hack/supervise_rollout.py:147,163`, with consumers in `.github/workflows/native-qualification.yaml:37`, `.github/workflows/promote-csi.yaml:47`, and `hack/promote_chart.py:50`. Deferred to the release worker.
- `cephfs-clone-denial-leaves-source-snapshot` at `pkg/csi/opennebula/cephfs.go:232,282,287,889,966`. A denied CephFS clone can leave a source snapshot behind.
- `gitops-validator-applies-patches-for-other-releases` at `hack/validate_upgrade_gitops.py:74-138,144`. The validator can apply patches intended for a different HelmRelease. Deferred to root and the release worker.
- `inventory-topology-write-can-cross-node-replacement` at `pkg/inventory/controller/controller.go:407,430,645`, `pkg/csi/driver/manual_node_targeting.go:325-336`, and `pkg/csi/driver/topology.go:17,36,99`. A topology write can target a replacement Node with the same name. Deferred to root.
- `lab-cluster-check-rebinds-relative-kubeconfig` at `hack/validate-release-lab.sh` and `hack/validate-staging-cephfs.sh:23,31,39,43,48,72,77`. A relative kubeconfig can resolve to a different cluster after the scripts change directory. Deferred to root.
- `lab-namespace-create-failure-allows-adoption` at `hack/validate-release-lab.sh:126,127` and its later workload steps. A failed namespace create can let two lab runs share one namespace. Deferred to root.
- `create-volume-can-succeed-outside-requisite-topology` at `pkg/csi/driver/topology.go:32,51`, `pkg/csi/driver/controllerserver.go:140,351,429,450,477`, and `pkg/csi/opennebula/datastore.go:188`. CreateVolume can place a disk outside the request's requisite topology. Deferred to root.

HUMAN declined `simplify-unused-hook-image-helpers` at `helm/opennebula-csi/templates/_helpers.tpl:76` as unrelated chart cleanup.

AI declined `simplify-duplicate-preflight-cleanup-simulator` at `pkg/csi/driver/preflight_rbac_render_test.go:305` to retain the required rendered behavior evidence for namespaced grant cleanup.

AI declined `simplify-unrelated-config-default-fixtures` at `pkg/csi/config/config_test.go:12`. The fixtures keep default-value assertions independent of ambient files and environment variables, as the feature-gate defaults test does. The isolation applies only to tests.

## 2026-11-23, 7.4.2 RC1 release tooling review corrections

- AI coordinator approved local-only source and test changes for the public/private evidence contract and the new reviewed `restricted_evidence_sha256` workflow input (Orca reply msg_fb61ae701825). Candidate and evidence inputs must hold no UIDs, node names, revision IDs, operator or change references, condition messages, commands or private URIs. Relationship checks must survive through opaque per-receipt aliases. The stable release carries only the chart and a public-safe summary with provenance hashes. Nothing is dispatched, uploaded or published.
- AI: Use deterministic first-seen aliases per namespace (`uid`, `node`, `revision`, `name`, `quarantine`) instead of salted or unsalted hashes. They reveal only cardinality, and they cannot be brute-forced from guessable node names. Re-projecting the same restricted receipt reproduces identical bytes.
- AI: Bind by raw-byte SHA-256 of the restricted receipt and by the candidate hash that receipt already approved. The projected receipt binds the projected candidate with the existing canonical candidate hash, so the stable validator runs unchanged on the projection. Approval truthiness and raw command and URI checks run on the restricted receipt before projection.
- AI: Accept runtime IDs only in the CRI `repo@sha256:` and dockershim `docker-pullable://repo@sha256:` forms. Bare `sha256:` and `docker://` IDs name local image configs and fail closed. Platform resolution remains possible only through explicit, image-specific `resolvedImageDigests`.
- AI: Bind platform digests to exact candidate references, including when mirror references share a pinned index digest. Validate the complete alias table before either supervisor mode reads live state.
- AI: Read dispatch inputs from the event file and stage them privately until qualification succeeds. Use compact JSON with the [qualification dispatch size check](docs/release-compatibility.md#native-qualification-evidence-custody).
- AI: Render and package the chart from the qualified Git tree so worktree files cannot enter the archive. Require committed chart metadata to match the qualified candidate before changing the chart version to stable.
- AI: Stable pod checks reject terminating pods and require one status per uniquely named declared container. The public projection keeps node aliases for node coverage and uses the candidate's release version grammar for Flux.
- AI: Stable qualification and chart packaging both require the inventory pin, when present, to match the complete CSI driver reference. This supersedes the round 15 and 16 digest-only qualification rule because the chart renders one shared reference. Runtime IDs from mirrors remain subject to the existing digest and alias checks. Separate inventory repositories in packaged charts require chart-owner approval.
- AI: The promotion check rejects a committed RC4 chart for an RC1 candidate. The integrated source matches the release tag, chart version, appVersion and driver image tag for 7.4.2 RC1. The archived RC4 artifacts keep their published identity.
- AI: Deferred work remains with its owners. The chart worker owns preflight, StorageClass, chart helpers and leadership test coverage. Provider safety owns datastore authority and clone cleanup. The implementation and provider lanes track webhook, affinity, topology, benchmark admission and diagnostics. CI fixture sanity is tracked separately. The image suffix check remains tracked with the inherited node expansion and CephFS lab tooling.
- AI coordinator approved the required `projection_sha256` input and the typed Pod Ready condition in the v1 projection (Orca reply msg_d1168dad0aef). Reviewers reproduce both hashes independently from restricted custody and compare them with the exact protected-run inputs.
- AI: Upload the two approved projected files. Promotion records the downloaded projection's raw SHA-256 in the summary for comparison with the reviewer's approved input.
- HUMAN: The public contract preserves exact OCI image pins (Orca reply msg_fb61ae701825). Runtime image IDs are normalized to the candidate repositories. This retains the approved image disclosure policy.
- AI: Staging dispatch workflows, Makefile Helm bootstrap, and the promotion TLS test remain tracked inherited work with the chart and integration lanes. Replacement-claim reprobe authority and raw CSI provider diagnostics remain with provider safety and implementation. The chart worker owns the StorageClass write grant when reconciliation is disabled.
- AI: Coordinator review and the rollout supervision follow-up own the pre-delete revision check. The lab tooling owner tracks filesystem growth verification in the node expansion lab. The implementation lane owns benchmark attribution to the requested datastore and effective feature-gate default coverage.
- AI: Add the inventory Deployment's typed `updatedReplicas` observation under the approved projection contract. Stable qualification requires the updated and ready counts to equal the desired count at the current generation.
- AI: Preserve the RC4 rollout contract by limiting strict Kubernetes version form, positive control workload replicas, typed and explicit replica readiness, distinct control workload identities, Pod Ready conditions, control pod termination checks, and exact typed container status coverage to stable qualification. Complete digest parsing, alias validation, duplicate container name and status rejection, exact OpenNebula patch validation, and duplicate JSON member rejection apply to ordinary evidence too because they protect the required evidence and image identity checks.
- AI: Provider safety and implementation own the PVC recovery authority policy. The implementation lane owns the node replacement race in topology label updates. The rollout and GitOps tooling follow-up owns HelmRelease selection in the validator.
- AI: Inventory pod revision remains an open stable-promotion gate. Deployment ownership and updated replica counts leave the pod-to-template relationship unverified. The coordinator owns approval of the projection contract that binds counted pods to the ReplicaSet for the current Deployment template.
- AI: Deployed chart package identity remains an open stable-promotion gate. The current evidence carries the Flux HelmRelease version. The coordinator owns approval of an evidence contract that independently binds the deployed chart bytes to the published candidate chart SHA-256.
- AI: Chart Pages serialization remains an open stable-promotion gate pending a release-policy decision on concurrent publication.
- AI: Independent approval remains an open stable-promotion gate. Reviewers must be independent of the dispatcher. The native qualification and stable promotion environment checks verify that required reviewers are configured. Enforcement of dispatcher independence needs coordinator approval.
- AI: Inline qualification dispatch remains an open release-workflow blocker. With the required pod UID aliases, the full three-cluster fixture exceeds the 65,535-character limit for a single controller with the snapshotter enabled and for three controller replicas even with the snapshotter disabled. The pre-dispatch check refuses oversized requests, and `project` preserves the full evidence in custody. Stable promotion for oversized projections needs a coordinator-approved transport or contract change that keeps full evidence coverage.
- AI: Recording collection start and completion remains open pending coordinator approval of an evidence schema change. `capturedAt` marks the start of workload collection for rollout freshness. Operators must complete the final readback well inside the observation window until the validator can check when all reads finished.
- AI: The lab tooling owner tracks aborting a run when namespace creation fails. The provider safety worker tracks cleanup of acknowledged CephFS clone seeds on cancellation.
- AI: The source chart alignment check passed for the integrated 7.4.2 RC1 candidate. Exact published chart and image readback and native qualification remain open.
- AI: The implementation and docs owner will decide the publication scope of historical lab evidence. The chart worker owns the foreign Helm StorageClass ownership finding. The provider safety worker owns the inventory datastore authority first-match finding.
- AI: The integrated chart defers creation of missing StorageClasses to Helm. Existing class recreation retains the documented hook ordering.
- AI: The chart worker owns the deferred finding that component defaults can shadow the shared driver API rate settings.
- AI: The inventory implementation lane owns the deferred datastore bridge diagnostic access policy and benchmark hostname fallback findings.
- AI: The implementation and provider owners track the deferred CephFS discovery failure after unrelated target teardown.
- AI: The implementation owner tracks the deferred maintenance placement finding involving a replacement claim. The implementation and chart owners track the deferred placement webhook finding involving pods without claims.
- AI: The provider owner tracks the deferred loss of the published-target guard after a failed reprobe.
- AI: Legacy refs remain an open stable-promotion gate. Earlier refs still carry the raw-input qualification and promotion workflows, so the protected environments need a coordinator-approved deployment ref policy. Until then, dispatch only from the corrected ref, and reviewers refuse legacy-ref runs.
- AI: Stable promotion continuation remains an open gate. A transient failure after a registry tag write strands the stable version at the no-overwrite guard. A continuation that verifies existing tags and writes only missing ones needs coordinator approval of the policy.
- AI: The ordinary rollout `check` still accepts an unrecorded (`null`) quarantine inventory, as at base 6efd011. Requiring recorded lists there would change rollout policy, so the coordinator decides it as an inherited rollout gate. Restricted qualification requires recorded lists.
- AI: The provider owner tracks the deferred finding that a failed NodeStage mount retires pending local-device recovery.
- AI: Residual risk: past dispatch inputs and artifacts cannot be cleaned up from source, and the runner cannot stop an operator from pasting private data into a dispatch input. Local `project` and `qualify --public` are the documented operator entry point. Stable promotion stays on hold until the custody step is in use.

## 2026-12-10, OpenNebula 7.4.2 target, `v<opennebula-host-version>` branching, and security/packaging hardening

- AI: Establish OpenNebula `7.4.2` (including `7.4.2-1` numeric package-revision variants) as the active compatibility target on branch `v7.4.2`. Future release/compatibility maintenance branches follow the `v<opennebula-host-version>` naming pattern (for example, `v7.4.2`).
- AI: Separate controller and node responsibilities cleanly at runtime and in Helm: only controller-mode pods (`--nodeid=""`) require `ONE_AUTH` and register `ControllerServer`, while node DaemonSet pods omit `ONE_AUTH`/`ONE_XMLRPC`, validate CephFS secrets/mount options against injection, write credential/session files atomically, and resolve CephFS recovery monitors via `OpenNebulaDatastore` CRs or persisted sessions.
- AI: Harden Helm defaults and RBAC: enforce restricted non-root `securityContext` (`65532:65532`, `readOnlyRootFilesystem: true`) across controller, inventory-controller, and hook pods (`Dockerfile` defaults to `65532:65532`; the node driver container explicitly retains root + `privileged` for mounts), move namespace-scoped leases/configmaps/validation resources into `Role`s, pass leader-election durations to all controller sidecars, exclude `kube-system` from the last-node webhook, default webhook `failurePolicy` to `Ignore` on single-replica controllers (`Fail` when >1 unless explicitly overridden), and support optional `existingSecret` / `certManager` webhook TLS.
- AI: Isolate `pkg/csi/test/e2e` into its own `pkg/csi/test/e2e/go.mod` gated by `//go:build e2e` so root `go.mod`/`go.sum` exclude `docker/docker`, `cluster-api`, `kind`, and `kubectl`, and add a root `.golangci.yml` v2 baseline verified by `golangci-lint` v2.15.0 in CI.
