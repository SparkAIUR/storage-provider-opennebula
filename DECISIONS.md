# Decisions

## Exact OpenNebula release compatibility

- HUMAN: Retain CSI and Helm release versions and use provider-qualified discovery references for exact OpenNebula patches. Treat 7.4.2 as a new validation target.
- AI: Bind the compatibility record to approved publication readback and reuse the full native contract for stable. See the [release compatibility policy](docs/release-compatibility.md).
- AI: Following the release coordinator's brief, new candidates name their exact OpenNebula target in the CSI tag, as in `v0.6.0-rc.1.one.7.4.2`. Legacy `-rc.N` candidates stay valid and stable keeps its plain `vX.Y.Z` name.
- AI: Share one strict tag parser between the candidate guard and the record helper, so a candidate the guard publishes can always be recorded. This also stops the guard accepting `-rc.0` and leading zeros, which no published candidate uses.
- AI: Enforce the candidate target in native receipt validation itself, because qualification and promotion do not run the record helper. Reject a candidate `chartVersion` that cannot be parsed, since its target cannot be checked.
- AI: Keep discovery references in the form `<OpenNebula patch>-csi.<CSI version>` without the tag suffix, so `v0.6.0-rc.1.one.7.4.2` is `7.4.2-csi.0.6.0-rc.1`.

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

## 2026-11-23, 7.4.2 RC1 release tooling review corrections

- HUMAN: The coordinator approved local-only source and test changes for the public/private evidence contract and the new reviewed `restricted_evidence_sha256` workflow input (Orca reply msg_fb61ae701825). Candidate and evidence inputs must hold no UIDs, node names, revision IDs, operator or change references, condition messages, commands or private URIs. Relationship checks must survive through opaque per-receipt aliases. The stable release carries only the chart and a public-safe summary with provenance hashes. Nothing is dispatched, uploaded or published.
- AI: Use deterministic first-seen aliases per namespace (`uid`, `node`, `revision`, `name`, `quarantine`) instead of salted or unsalted hashes. They reveal only cardinality, and they cannot be brute-forced from guessable node names. Re-projecting the same restricted receipt reproduces identical bytes.
- AI: Bind by raw-byte SHA-256 of the restricted receipt and by the candidate hash that receipt already approved. The projected receipt binds the projected candidate with the existing canonical candidate hash, so the stable validator runs unchanged on the projection. Approval truthiness and raw command and URI checks run on the restricted receipt before projection.
- AI: Accept runtime IDs only in the CRI `repo@sha256:` and dockershim `docker-pullable://repo@sha256:` forms. Bare `sha256:` and `docker://` IDs name local image configs and fail closed. Platform resolution remains possible only through explicit, image-specific `resolvedImageDigests`.
- AI: Bind platform digests to exact candidate references, including when mirror references share a pinned index digest. Validate the complete alias table before either supervisor mode reads live state.
- AI: Read dispatch inputs from the event file and stage them privately until qualification succeeds. Use compact JSON with the [qualification dispatch size check](docs/release-compatibility.md#native-qualification-evidence-custody).
- AI: Render and package the chart from the qualified Git tree so worktree files cannot enter the archive. Require committed chart metadata to match the qualified candidate before changing the chart version to stable.
- AI: Stable pod checks reject terminating pods and require one status per uniquely named declared container. The public projection keeps node aliases for node coverage and uses the candidate's release version grammar for Flux.
- AI: Stable qualification and chart packaging both require the inventory pin, when present, to match the complete CSI driver reference. This supersedes the round 15 and 16 digest-only qualification rule because the chart renders one shared reference. Runtime IDs from mirrors remain subject to the existing digest and alias checks. Separate inventory repositories in packaged charts require chart-owner approval.
- AI: The chart worker and integration own RC1 chart and image-tag alignment and preservation of the published RC4 record. The local promotion check rejects the committed RC4 chart for an RC1 candidate.
- AI: Deferred work remains with its owners. The chart worker owns preflight, StorageClass, chart helpers and leadership test coverage. Provider safety owns datastore authority and clone cleanup. The implementation and provider lanes track webhook, affinity, topology, benchmark admission and diagnostics. CI fixture sanity is tracked separately. The image suffix check remains tracked with the inherited node expansion and CephFS lab tooling.
- HUMAN: The coordinator approved the required `projection_sha256` input and the typed Pod Ready condition in the v1 projection (Orca reply msg_d1168dad0aef). Reviewers reproduce both hashes independently from restricted custody and compare them with the exact protected-run inputs.
- AI: Upload the two approved projected files. Promotion records the downloaded projection's raw SHA-256 in the summary for comparison with the reviewer's approved input.
- HUMAN: The public contract preserves exact OCI image pins (Orca reply msg_fb61ae701825). Runtime image IDs are normalized to the candidate repositories. This retains the approved image disclosure policy.
- AI: RC1 metadata remains with the chart worker and integration. Staging dispatch workflows, Makefile Helm bootstrap, and the promotion TLS test remain tracked inherited work with the chart and integration lanes. Replacement-claim reprobe authority and raw CSI provider diagnostics remain with provider safety and implementation. The chart worker owns the StorageClass write grant when reconciliation is disabled.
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
- AI: RC1 chart identity remains an open stable-promotion gate. The chart worker and release integration must align the RC4 chart version, appVersion, and default image tag in the RC1 source with `v0.6.0-rc.1.one.7.4.2` and preserve the published RC4 record.
- AI: The implementation and docs owner will decide the publication scope of historical lab evidence. The chart worker owns the foreign Helm StorageClass ownership finding. The provider safety worker owns the inventory datastore authority first-match finding.
- AI: The chart worker owns the deferred finding that the pre-upgrade hook can create a new StorageClass before the Helm upgrade succeeds.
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
