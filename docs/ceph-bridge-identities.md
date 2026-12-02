# Ceph bridge identity bindings and RC2 hooks

RC1 publication completed, but hpldb's mandatory pre-upgrade preflight rejected its Ceph datastore because BRIDGE_LIST used IP endpoints while registered hosts used names. That hook failed before any CSI workload update. RC2 corrects identity authorization without changing backend configuration or treating unknown bridges as safe. Existing RC1 artifacts, failed Job/Pod and hook inputs remain separate evidence. Native rollout acceptance is still open.

## Binding configuration

The only chart setting is `driver.cephBridgeIdentities`. Its default is an empty object, rendered as an empty `ONE_CSI_CEPH_BRIDGE_IDENTITIES` environment value. A configured value is a JSON object in that environment variable:

```yaml
driver:
  cephBridgeIdentities:
    version: 1
    datastores:
      - datastoreID: 42
        configFingerprint: sha256:803e93cd0835b28d721ac07e4d33a3b7cd753514b5c3f5760d26e503eb4abe95
        endpoints:
          - endpoint: 192.0.2.10
            hostID: 7
            hostName: bridge-a.example.invalid
```

This is a fictional example, using documentation-only addresses and names. Its fingerprint corresponds to the canonical bytes below, not to any production datastore. Production bindings must come from independently reviewed operator inventory and current provider readback.

The parser rejects unknown versions/fields, duplicate JSON object keys, repeated datastore IDs or endpoints, conflicting host ID/name pairs, missing IDs, invalid fingerprints and incomplete entries. Explicit hostID 0 is valid; an omitted hostID is invalid. Every JSON configuration must have version 1 and a datastores array; a literal `{}` environment value is invalid. The chart's empty object renders an empty environment value instead. Empty environment configuration permits only unambiguous literal registered host names. There is no allow-unregistered switch or alternate configuration key.

Bindings are durable reviewed configuration. They are parsed once per component and passed explicitly to the persistent-disk provider, preflight and inventory. Every prerequisite decision reads a fresh host pool. Current host ID and exact name must agree in both directions, uniquely. Datastore configuration drift invalidates its fingerprint; rename or ID reuse invalidates a binding. Extra binding endpoints that disappeared from BRIDGE_LIST also fail. The driver performs no SSH, DNS lookup, suffix inference or evidence-URI fetch. IP reassignment outside OpenNebula remains the operator's inventory responsibility. There is no arbitrary binding expiry, monitoring timestamp requirement or periodic renewal.

## Fingerprint contract

`opennebula.CephBridgeConfigFingerprint` exports the deterministic fingerprint. For an audited Ceph RBD datastore, preflight emits `datastore_ID_bridge_fingerprint` with the current non-secret digest whenever it can compute it, even when the later identity eligibility check fails. Use the reviewed candidate's read-only preflight to obtain that digest before activation and check the feasibility result separately.

The digest is lowercase SHA256 of the compact `encoding/json` representation of the following versioned fields, in this exact order:

```json
{"version":1,"datastoreID":42,"category":"IMAGE","backend":"ceph-rbd","dsMad":"ceph","tmMad":"ceph","diskType":"RBD","bridges":["192.0.2.10"],"monitors":["monitor.example.invalid:6789"],"pool":"volumes","user":"csi","rbdFormat":"","ecPool":""}
```

Datastore ID is numeric. Category and disk type are trimmed and uppercased; driver names are trimmed and lowercased. Ceph/rbd/ceph-rbd backend aliases canonicalize to ceph-rbd. Bridge tokens use Bash's default space, tab and newline separators, in their original order. Supported tokens are bare IPv4/IPv6 addresses without zones or brackets, or ASCII host/SSH aliases of at most 253 bytes beginning with a letter/digit and containing only letters/digits, dot, underscore or hyphen. Named endpoint ports, usernames, commas, shell metacharacters, globs, quotes, slashes, control characters and non-IFS whitespace are unsupported and rejected. Repeated endpoints are rejected. The parser, fingerprint and checker share this validator. The monitor list uses the driver's comma/semicolon/whitespace normalization and preserves order. Pool, user, RBD format and EC-pool name are trimmed and remain case-sensitive. An empty monitor list encodes as an array; an empty bridge list is rejected. Bridge or monitor reordering changes the digest. Capacity, provider state, timestamps, secret references/values, key values and configuration-file paths/contents are excluded. No credential or secret material is printed by this diagnostic.

## Every selectable endpoint must be verified

OpenNebula 7.4.0 and the pinned 7.4.1 code try to remove literal registered NAMEs in err, dsbl or off state. If the onehost CLI query fails, remove_off_hosts emits the original BRIDGE_LIST, and get_destination_host does not reject that fallback. A successful driver host-pool query cannot prove that later CLI filtering succeeds. RC2 therefore verifies EVERY configured endpoint, regardless of literal/alias spelling. Every identity must be unique and currently MONITORED state 2; disabled, monitoring-disabled, monitoring-error, offline, unknown and ambiguous members all block allocation even beside a healthy member. See the [pinned libfs.sh](https://raw.githubusercontent.com/OpenNebula/one/108d8922c2073b0950281bc3f8ed86782e527fff/src/datastore_mad/remotes/libfs.sh).

The remaining endpoints can be selected by image ID modulo count or randomly. No filtering exemption is used. A canceled or failed host observation blocks allocation. Mandatory preflight fails feasibility if an audited datastore has an explicit bridge binding but does not use the Ceph RBD bridge path. For a matched binding, the feasibility diagnostic says "reviewed Ceph bridge binding and current registered-host eligibility verified". Eligible unbound datastores with literal registered host names report "literal registered Ceph bridge hosts are eligible". Native lifecycle tests still have to verify Ceph authentication, pool permissions, and allocation.

Provider extraction preserves the raw BRIDGE_LIST before token validation, including leading and trailing non-IFS whitespace. Preflight fingerprinting, inventory eligibility and runtime provisioning therefore reject the same malformed provider values. New clones check bridge prerequisites and datastore authorization before normalizing legacy source metadata. Retries check the selected target datastore before normalizing inherited target metadata, while retaining durable origin and ownership validation. Rejected prerequisites or authorization cannot trigger these identity writes.


## Failed hook retention

The preflight Job and its RBAC objects share one release-revision name. The reconcile Job, its identity objects and its input ConfigMap share another. Truncation preserves the suffix within 63 characters. The Jobs reference the ServiceAccount and any reconcile input for their revision. Chart version does not affect these names. [Preflight permissions](../helm/opennebula-csi/README.md#preflight)

Hook Jobs use the `hook-succeeded` deletion policy and have no finished-job TTL. The mandatory preflight ServiceAccount, ClusterRole and ClusterRoleBinding and the reconcile input ConfigMap use `before-hook-creation` alone. The mandatory namespaced Role and RoleBinding run at weights `-20` and `-10` and use `before-hook-creation,hook-succeeded`. Helm 3.21.4 attempts to remove them after all hooks succeed or when a later Job fails while Helm watches for completion. If an interruption or API error leaves grants behind, follow the scoped cleanup procedure below. [Helm hook execution](https://raw.githubusercontent.com/helm/helm/v3.21.4/pkg/action/hooks.go)

Advisory namespaced grants are ordinary release resources. Every referenced Secret namespace must exist when Helm applies them. A missing namespace can cause a release error even though the advisory Job's check outcome is nonblocking by default. The advisory Job, ServiceAccount, ClusterRole and ClusterRoleBinding use `resource-policy: keep` to preserve failure evidence. On upgrade, Helm 3.21.4 logs and skips errors encountered while pruning removed resources, so the upgrade can succeed with old grants still present. A later uninstall uses the current manifest. Follow the scoped cleanup procedure below for any grants left behind. A newer upgrade can prune the previous revision's advisory grants while its Job is still running. A superseded Job may report a Secret access failure for valid configuration. Read the newest revision's Job or rerun the check. Mandatory preflight's hook Job completes before the release proceeds. [Helm resource pruning](https://raw.githubusercontent.com/helm/helm/v3.21.4/pkg/kube/client.go)

Both Jobs retain backoffLimit 0 and a 300-second deadline. Do not automatically retry or reuse a failed release revision. Retained old Jobs, bootstrap resources and input ConfigMaps require explicit operator cleanup only after their evidence has been captured and reviewed. RC2 does not delete the fixed-name RC1 hook or its inputs.

For current candidate versions, publication ownership, artifact preservation and native qualification gates, follow the [upgrade and qualification runbook](opennebula-74-upgrade.md).

A clearly named Helm lifecycle fixture parses real rendered hooks through Helm's manifest sorter, seeds the fixed-name RC1 failed Job/Pod/bootstrap/input state, then models Helm 3.21.4 cleanup after later hook failures across RC2 revisions. It proves retained inputs and references without claiming a live Helm run. Long-name and multi-digit revision render checks are separate. Root's read-only post-attempt comparison found existing hpldb StorageClass specs unchanged; this repair preserves hook order. The unrelated queue regression fixture seeds its intended empty ConfigMap and bounds its Patch barrier, while retaining all admission, cancellation and completion-order assertions. Production queue behavior is unchanged.

### Hook authorization failures

Helm can start a hook Job as soon as it creates the ordered bindings, before the API server authorizing the Job's requests observes them. With `backoffLimit: 0`, a transient `Forbidden` can fail an otherwise valid attempt.

- Reconcile reads its revision's input ConfigMap before reading any StorageClass. A denial on that first GET stops the hook before any StorageClass write.
- Mandatory preflight fails and blocks the release if it cannot read a configured Secret.

When both hooks are enabled on upgrade, reconcile runs first. Any later mandatory preflight failure can leave a recreated StorageClass in place. The hooks provide no rollback for that write. Before retrying, inspect the hook Job results and the current StorageClass UID and spec, then correct the failed inputs.

Inspect the failed Job or Pod logs for the exact denied request before retrying. Check the ServiceAccount namespace and name, the resource reference, and the grant in the failed revision's manifest. Correct any missing grant or incorrect reference. If the configuration is valid and the first read appears to have failed during RBAC propagation, follow the existing Helm procedure for a new attempt with a new revision. Preserve the failed revision's evidence.

## Preflight grant cleanup

Use this procedure for legacy cluster-wide Secret grants on clusters that ran a pre-fix chart with preflight Secret refs, namespaced grants left by failed hooks or advisory pruning, and grants restored by rollback or re-upgrade. The chart renders grants for the current revision. Operators verify and revoke eligible leftovers. Publication and upgrades on unaffected clusters are independent of this cleanup. The same checks apply to [reconcile identity cleanup](#reconcile-identity-cleanup).

1. Use historical release and hook manifests to locate candidates, including revision-named `<fullname>-preflight-r<N>` grants and the fixed-name RC1 `<fullname>-preflight` grants. For a legacy preflight ClusterRole, verify that it still grants access to the core `secrets` resource. Check each candidate's kind, exact name, and namespace or cluster scope against the current release manifests and hooks, any pending revision, and any planned rollback or re-upgrade target. An object that appears in any of those remains protected. If rollback made a legacy grant current again, move to an approved revision that omits it before considering cleanup.
2. Read back each live candidate and verify ownership against the release name and namespace annotations and the recorded object identity. For hooks without release annotations, corroborate ownership with the archived hook manifest and its ServiceAccount identity. Resolve each binding by its exact `roleRef` and record its ServiceAccount subject names and namespaces. Escalate shared or ambiguous ownership to the coordinator.
3. Preserve failed Jobs and their Pods, preflight ServiceAccounts, and reconcile input ConfigMaps under the retention contract. Confirm that no active Job or Pod uses any bound or cleanup-candidate ServiceAccount.
4. The coordinator verifies the target cluster, release state, exact object identities and observed UIDs, then obtains explicit authorization and hands the list to the operator. Keep release changes paused from the final manifest and live-state checks through deletion. Delete approved bindings first, then their approved roles, then any approved reconcile ServiceAccount. Delete each object individually by name and scope with `DeleteOptions.preconditions.uid` set to its verified UID. Recheck eligibility and authorization if the release state or object identity changes.

### Reconcile identity cleanup

The reconcile identity objects are `pre-upgrade` hooks with `before-hook-creation,hook-succeeded`. Helm creates the ServiceAccount, ClusterRole and Role at weight `-20` and their bindings at `-15`, ahead of the Job at `-10`. This ordering supplies the identity on the first upgrade from a chart that ran the Job as the controller.

Helm 3.21.4 attempts to remove the reconcile identity after the hooks succeed or when a later Job fails while Helm watches it. If the API rejects Job creation, for example when a Job quota is full, Helm returns before that cleanup. An interruption or failed API delete can also leave grants in place. A later revision uses a different name. [Helm hook execution](https://raw.githubusercontent.com/helm/helm/v3.21.4/pkg/action/hooks.go)

Use the archived hook manifests to identify the failed revision's `<fullname>-storageclass-reconcile-r<N>` ServiceAccount, ClusterRole, ClusterRoleBinding, Role and RoleBinding. Apply steps 1–4 above to those exact objects. Capture and review any retained Job, Pod and input ConfigMap before revoking the identity.

### Rollback and re-upgrade

Helm rollback replays the target revision's stored manifest. An affected pre-fix advisory revision stores its `resource-policy: keep` ClusterRole and ClusterRoleBinding as ordinary resources. Rollback can recreate those objects and restore cluster-wide reads of the configured Secret names. The affected pre-fix mandatory grants use `pre-install` and `pre-upgrade` hooks. Those events are outside Helm rollback, but a GitOps re-upgrade to a pre-fix chart runs the old `pre-upgrade` hooks and can recreate their grants.

Before rollback or re-upgrade, inspect the exact target's manifest and hooks. The current mandatory configuration and any approval for an exact rollback target are bound to their own manifests and hook events. A target that restores broader Secret grants requires separate authorization and fresh grant readback afterward. Apply the same cleanup eligibility checks to any restored grants using that readback.
