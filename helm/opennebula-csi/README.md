# opennebula-csi Helm Chart

This chart deploys the SparkAI OpenNebula CSI driver into Kubernetes.

It installs:

- the CSI controller StatefulSet
- the CSI node DaemonSet
- service accounts and RBAC
- optional metrics Services and ServiceMonitors
- optional preflight validation Job
- optional StorageClass objects

Images published for this chart:

- `ghcr.io/sparkaiur/opennebula-csi:<tag>`
- `docker.io/nudevco/opennebula-csi:<tag>`

Chart repo:

- Historical channel: `https://sparkaiur.github.io/storage-provider-opennebula/charts/`. Current candidate and qualified stable channels are documented in the [upgrade runbook](../../docs/opennebula-74-upgrade.md).

Operator debugging guide:

- [DEBUGGING.md](./DEBUGGING.md)

## What This Chart Supports

- OpenNebula disk-backed PVC provisioning on explicitly configured datastores
- datastore selection policies: `least-used`, `ordered`, `autopilot`
- local, Ceph RBD, and SparkAI CephFS datastore backends
- `ReadWriteOnce`, `ReadOnlyMany`, and CephFS-backed filesystem volumes for `ReadWriteOnce`, `ReadOnlyMany`, and `ReadWriteMany`
- metrics and preflight checks
- [volume expansion](../../README.md#volume-expansion) and [snapshot/clone workflows](../../README.md#snapshots-and-clones) within the driver's current support contract
- gated alpha features for CephFS snapshot/clone and CephFS self-healing

## Prerequisites

- Kubernetes cluster with CSI sidecar compatibility for the versions used by this chart
- OpenNebula API endpoint reachable from controller, inventory-controller, and preflight pods (node DaemonSet pods do not receive `ONE_XMLRPC` or `ONE_AUTH`); see [supported versions](../../README.md)
- OpenNebula credentials available either in an existing Secret or inline through Helm values (mounted into controller/inventory/preflight pods only)
- OpenNebula datastores prepared for the backends you intend to use
- for CephFS:
  - a `FILE` datastore with the SparkAI CephFS attributes
  - Ceph monitors reachable from the pods (discovered on node pods from `OpenNebulaDatastore` CRs or persisted sessions without `ONE_AUTH`)
  - provisioner and node-stage secrets available in Kubernetes

Controller, inventory-controller, preflight, and storageclass-reconcile containers run as non-root UID/GID `65532` with `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, dropped `ALL` capabilities, `RuntimeDefault` seccomp profile, and a writable `/tmp` `emptyDir`. Node sidecars harden their `securityContext` similarly, while the `opennebula-csi` node plugin container retains root (`runAsUser: 0`) and `privileged: true` for kernel/FUSE mounts.

## Install

Add the chart repo:

These commands use the historical stable channel. For this candidate, follow the [upgrade runbook](../../docs/opennebula-74-upgrade.md).

```bash
helm repo add sparkai-opennebula https://sparkaiur.github.io/storage-provider-opennebula/charts/
helm repo update
```

### Install with an Existing Secret

Create the auth secret:

```bash
kubectl -n kube-system create secret generic opennebula-csi-auth \
  --from-literal=credentials='oneadmin:changeme'
```

Install the chart:

```bash
helm upgrade --install opennebula-csi sparkai-opennebula/opennebula-csi \
  --namespace kube-system \
  --create-namespace \
  --set credentials.existingSecret.name=opennebula-csi-auth
```

### Install with Inline Credentials

```bash
helm upgrade --install opennebula-csi sparkai-opennebula/opennebula-csi \
  --namespace kube-system \
  --create-namespace \
  --set oneApiEndpoint=http://opennebula.example.com:2633/RPC2 \
  --set credentials.inlineAuth='oneadmin:changeme'
```

Inline auth is supported for convenience. An existing Secret is the preferred production path.

## Typical Configuration Patterns

### Single Datastore

```yaml
driver:
  defaultDatastores:
    - "111"

storageClasses:
  - name: opennebula-csi
    reclaimPolicy: Delete
    allowVolumeExpansion: true
    volumeBindingMode: WaitForFirstConsumer
    parameters:
      datastoreIDs: "111"
      fsType: "xfs"
      cache: "none"
      driver: "raw"
```

For local-style datastores (`local`, `fs`, `fs_lvm`, `fs_lvm_ssh`), prefer `WaitForFirstConsumer`. It lets Kubernetes choose a node first, which gives the driver and OpenNebula the best chance to select a compatible placement. Treat these classes as node-sensitive RWO storage, not portable storage.

### Multiple Datastores with Fallback

```yaml
driver:
  defaultDatastores:
    - "100"
    - "101"
    - "102"
  datastoreSelectionPolicy: least-used
```

### CephFS Filesystem StorageClass

```yaml
driver:
  defaultDatastores:
    - "300"
  allowedDatastoreTypes:
    - local
    - ceph
    - cephfs

storageClasses:
  - name: opennebula-cephfs
    reclaimPolicy: Delete
    allowVolumeExpansion: true
    volumeBindingMode: Immediate
    parameters:
      datastoreIDs: "300"
      csi.storage.k8s.io/provisioner-secret-name: cephfs-provisioner
      csi.storage.k8s.io/provisioner-secret-namespace: kube-system
      csi.storage.k8s.io/controller-expand-secret-name: cephfs-provisioner
      csi.storage.k8s.io/controller-expand-secret-namespace: kube-system
      csi.storage.k8s.io/node-stage-secret-name: cephfs-node-stage
      csi.storage.k8s.io/node-stage-secret-namespace: kube-system
```

CephFS-backed filesystem volumes can now be provisioned for single-node and multi-node filesystem access:

- `ReadWriteOnce`
- `ReadOnlyMany`
- `ReadWriteMany`

The driver uses the CephFS shared-filesystem path when the StorageClass resolves exclusively to CephFS datastores or explicitly uses `sharedFilesystemPath` / `sharedFilesystemSubvolumeGroup`. Do not mix CephFS and image-backed datastore IDs in the same StorageClass.

Recommended secret split for dynamic CephFS:

- `cephfs-provisioner`
  - used by the controller for `ceph fs subvolume create`, `rm`, `getpath`, and later resize/snapshot/clone flows
  - should use a stronger Ceph identity with monitor, MDS, OSD, and `mgr` caps sufficient for CephFS subvolume lifecycle
- `cephfs-node-stage`
  - used by the node plugin for `ceph-fuse` mounts and the opt-in kernel CephFS mount path
  - should use a narrower mount-oriented Ceph identity

For the staging lab, the working split is:

- provisioner user: `client.opennebula-csi`
- node-stage user: `client.opennebula-csi-node`

If dynamic CephFS fails with an error like:

```text
does your client key have mgr caps?
```

the provisioner secret is using a Ceph user without sufficient `mgr` privileges for subvolume lifecycle commands.

The controller sidecar also needs a longer CSI RPC timeout than the default for long-running create, attach, detach, and resize flows. The chart now renders:

```text
csi-provisioner --timeout=960s
```

Without that timeout increase, the driver may successfully complete the backend work but the external sidecar can still report `DeadlineExceeded`.

For CephFS expansion, add the standard CSI controller-expand secret refs to the StorageClass. In practice this is usually the same secret as the provisioner path:

```yaml
parameters:
  csi.storage.k8s.io/controller-expand-secret-name: cephfs-provisioner
  csi.storage.k8s.io/controller-expand-secret-namespace: kube-system
```

For static CephFS filesystem volumes, `sharedFilesystemPath` must already exist in the filesystem. The driver will mount that path, but it does not create the directory for you.

`cephfsMounter` defaults to `fuse`. Set `cephfsMounter: kernel` only when `featureGates.cephfsKernelMounts=true` and the host kernel already exposes CephFS client support. On Omni/Talos that support must come from the node image or system extensions on every worker that may mount the volume.

### Alpha Feature Gates

```yaml
featureGates:
  cephfsSnapshots: true
  cephfsClones: true
  cephfsSelfHealing: true
  cephfsPersistentRecovery: true
  cephfsKernelMounts: true
```

For topology setup and inventory-managed node labels, see [topology accessibility](../../README.md#topology-accessibility).

For local-backed StorageClasses:

- prefer `volumeBindingMode: WaitForFirstConsumer`
- keep `featureGates.compatibilityAwareSelection=true`
- do not assume the driver will live-migrate local PVC data between nodes
- see the [local datastore placement guidance](../../README.md#local-datastore-placement-guidance) for hotplug serialization, queue behavior and the node-side discovery budget
- if a VM stays non-ready through the full timeout, the driver puts that VM into a temporary hotplug cooldown and rejects further hotplug work with retryable `Unavailable`
- recreating MinIO tenants with local-backed PVCs should still be treated as node-sticky; use Ceph RBD or CephFS if the workload must remain portable across nodes
- use Ceph RBD for portable attached-disk RWO and CephFS for portable filesystem RWO or RWX

### Restart-optimized local StatefulSets

For MinIO-like StatefulSets on local datastores, the chart can enable a best-effort same-node restart fast path. It is enabled at the driver level by default, but only activates for PVCs that opt in with annotations.

Opt-in example:

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: minio
spec:
  serviceName: minio
  replicas: 3
  selector:
    matchLabels:
      app: minio
  template:
    metadata:
      labels:
        app: minio
    spec:
      containers:
        - name: minio
          image: quay.io/minio/minio:latest
          args: ["server", "/data"]
          volumeMounts:
            - name: data
              mountPath: /data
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

Behavior:

- on `ControllerUnpublishVolume`, the driver keeps the local disk attached for a short grace period instead of detaching immediately
- if the replacement pod is scheduled back to the same node during that grace window, the driver reuses the existing attachment and skips detach/reattach
- if the pod lands on a different node while sticky reuse, maintenance mode, local-device recovery, or last-known-good history still protects the volume, the controller rejects the cross-node publish with retryable `Unavailable`
- stale same-node detaches are treated as successful when Kubernetes still desires the PVC on that node
- expired sticky state is cleared without detach when OpenNebula already reports the old-node attachment absent

### ConfigMap-driven maintenance mode

For rolling node maintenance, set `maintainenceMode=true` or `maintenanceMode=true` in `opennebula-csi-hotplug-state` in the driver namespace. The controller will prepare eligible local non-CephFS `ReadWriteOnce` volumes, publish `maintainenceReady=true`, inject required same-node affinity for eligible pods, hold maintenance detaches without physical OpenNebula detach, and reject cross-node attach attempts with retryable `Unavailable`.

When maintenance ends, set the mode key to `false`. The controller removes both ready keys and releases maintenance holds gradually using `driver.maintenanceMode.releaseMinSeconds` and `driver.maintenanceMode.releaseMaxSeconds`.

This path is now a hard same-node safety gate until the driver proves release safety or an operator sets `storage-provider.opennebula.sparkaiur.io/allow-cross-node-until=<RFC3339>` on the PV. Active protection returns retryable `Unavailable`; repair-required states such as missing image records, metadata drift, or wrong-device identity return `FailedPrecondition`.

### OpenNebula metadata drift guard

For local non-CephFS `ReadWriteOnce` volumes, the controller checks OpenNebula image ownership and VM disk records before cross-node attach. If the image still reports a different VM owner, or detach fails while ownership metadata remains, the driver returns `FailedPrecondition` with actionable owner VM, image, disk, and target details instead of issuing another blind hotplug request.

Repeated matching failures are persisted in `opennebula-csi-volume-quarantine-state` for a temporary quarantine window. The guard is read-only: it never edits OpenNebula DB state and never runs host-level repair commands.

### Local Device Recovery

When the node plugin cannot discover the device inside the guest, it records a typed missing-device report in `opennebula-csi-node-device-state`. The controller leader watches those reports and, after the configured threshold, evaluates same-node recovery for eligible local non-CephFS `ReadWriteOnce` volumes.

See the [recovery authority and device identity contract](../../docs/v0.5.29-review-followup.md#implemented-corrections) for provider completion, terminal states, and confirmation through filesystem staging or raw-block publishing.

This recovery path never moves a volume to a different node. It skips CephFS, RWX, non-local backends, missing desired state, NotReady Kubernetes nodes, and non-running OpenNebula VMs. Failed recovery attempts are rate-limited with `driver.localDeviceRecovery.cooldownSeconds` and capped with `driver.localDeviceRecovery.maxAttemptsPerVolume`. Repeated missing-device reports for the same `(volume, node, failure-class)` attach to the active recovery episode instead of resetting the counters.

The `runtime_republish` method attaches only after typed inspection proves the image has no VM owner or disk record. Lookup errors do not prove absence. Metadata-attached disks require manual repair after consumers are drained. Automatic recovery never detaches them, and no operator force flag bypasses this restriction.

OpenNebula metadata attachment is no longer treated as final proof of healing. It is sequencing evidence only.

If same-node restage observes a different local block device identity than the last healthy stage, the driver records `wrong_device_identity` and returns `FailedPrecondition`. Report and repair-record retirement follow the [recovery authority contract](../../docs/v0.5.29-review-followup.md#implemented-corrections).

`wrong_device_identity` is repair-required only. The controller preserves that failure class in `opennebula-csi-node-device-state`, emits a dedicated skipped-recovery signal, and never re-enters automatic detach/attach recovery for that report. Support bundles now surface asserted controller hints separately from independently observed device evidence, and node-side persisted session identity is available through `--mode=local-disk-sessions`.

Stale late `ControllerPublishVolume` and `ControllerUnpublishVolume` calls are fenced twice: once before queue admission and again inside queued work immediately before any OpenNebula mutation. When fresh API state shows the request is dead, the driver drops or short-circuits the late request instead of issuing physical attach/detach churn.

### Attacher freshness and stale work

The chart now exposes attacher-specific queue tuning:

- `controller.attacher.workerThreads`
- `controller.attacher.retryIntervalStartSeconds`
- `controller.attacher.retryIntervalMaxSeconds`
- `controller.attacher.httpEndpointEnabled`
- `controller.attacher.extraArgs`

Use the attacher HTTP endpoint and Prometheus workqueue metrics to watch for long-lived stale memory after `VolumeAttachment` deletion. The most actionable signals are rising `workqueue_depth`, `workqueue_unfinished_work_seconds`, `workqueue_longest_running_processor_seconds`, and repeated `timed out waiting for external-attacher` events or logs with no matching live `VolumeAttachment` in the API.

The sanctioned mitigation for stale attacher in-memory work remains a controller pod restart. Driver-side stale-request fencing prevents physical churn, but a restart is still the bounded way to flush dead sidecar queue state quickly when metrics and events show it is stuck.

`v0.4.7` adds four supporting behaviors on top of that restart fast path:

- node-side device discovery prefers `/dev/disk/by-id` with a cache-backed serial lookup
- same-node hotplug work is queued fairly instead of failing fast
- a mutating webhook adds a soft last-node preference to eligible local single-writer pods
- a conservative attachment reconciler repairs stale OpenNebula and `VolumeAttachment` drift

To opt out of the soft last-node preference for a specific Pod or PVC, set:

```yaml
metadata:
  annotations:
    storage-provider.opennebula.sparkaiur.io/last-node-preference: "disabled"
```

For a bounded emergency override that allows one protected cross-node move, annotate the PV:

```yaml
metadata:
  annotations:
    storage-provider.opennebula.sparkaiur.io/allow-cross-node-until: "2026-05-04T18:30:00Z"
```

For local, single-writer, non-shared volumes, operators can also supply an explicit placement target for debugging and repair workflows.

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
- For the deprecated `storage-provider.opennebula.sparkaiur.io/preferred-last-node` fallback, see [compatibility guidance](DEBUGGING.md#deprecated-annotation).

When `driver.lastNodePreference.webhook.failurePolicy` is empty (`""`, default), the chart sets `Ignore` for `controller.replicaCount <= 1` and `Fail` for `controller.replicaCount > 1` (explicit `"Fail"` or `"Ignore"` overrides this). The webhook excludes `kube-system` via `namespaceSelector` and excludes chart infrastructure pods via `matchConditions`. TLS can use the default auto-generated Secret fallback, an operator-managed `existingSecret` (omitting `lookup` and inline Secret creation), or `certManager`.

## Values Reference

`Required` meanings:

- `No`: safe default exists
- `Yes`: must be set
- `Conditional`: required only when the related feature is used

### Global Values

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `nameOverride` | Override the chart name portion used for generated resource names. | `""` | No |
| `fullnameOverride` | Override the full generated release name. | `""` | No |
| `namespaceOverride` | Override the namespace used by chart resources. | `""` | No |
| `oneApiEndpoint` | OpenNebula XML-RPC endpoint exposed to the driver as `ONE_XMLRPC`. | `"http://localhost:2633/RPC2"` | Conditional |
| `imagePullSecrets` | Image pull secrets added to controller, node, and preflight pods. | `[]` | No |
| `debugPort` | Optional debug port exposed on the driver containers. | `null` | No |

### Credentials

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `credentials.existingSecret.name` | Name of an existing Secret containing OpenNebula credentials. | `""` | Conditional |
| `credentials.existingSecret.key` | Secret key inside `credentials.existingSecret.name` used for `ONE_AUTH`. | `"credentials"` | No |
| `credentials.inlineAuth` | Inline OpenNebula credentials used to create a Secret from the chart. | `""` | Conditional |

One of `credentials.existingSecret.name` or `credentials.inlineAuth` must be set. For the release-blocking preflight hook, see the [preflight requirements](#preflight).

### Image

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `image.repository` | Driver image repository used by controller, node, and default preflight image selection. | `"nudevco/opennebula-csi"` | No |
| `image.tag` | Driver image tag. | See [values.yaml](./values.yaml). | No |
| `image.digest` | OCI digest, including `sha256:`, used instead of the tag when non-empty. Applies to controller, node, inventory and default hook images. | See [values.yaml](./values.yaml). | No |
| `image.pullPolicy` | Image pull policy for the driver image. | `"IfNotPresent"` | No |

### Sidecar images and probes

`sidecarImages` configures `provisioner`, `attacher`, `resizer`, `snapshotter`, `registrar` and `liveness`. Each accepts `repository`, `tag` and `digest`; a non-empty digest takes precedence over its tag. See [values.yaml](./values.yaml) for the pinned versions. The legacy snapshotter override is documented [below](#snapshotter).

`probes.enabled` controls startup, liveness and readiness probes for the controller and node driver containers. Tune `probes.startup`, `probes.liveness` and `probes.readiness` using the timing fields in [values.yaml](./values.yaml). Controller readiness checks the webhook's HTTPS `/readyz` endpoint when the webhook is enabled; other probes use the liveness sidecar's `/healthz` endpoint.

### Driver

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `driver.cephBridgeIdentities` | Operator-reviewed Ceph bridge bindings; see the [binding configuration contract](../../docs/ceph-bridge-identities.md#binding-configuration). | See [values.yaml](./values.yaml). | Conditional |
| `driver.logLevel` | Kubernetes `-v` log level passed to the driver binary. | `5` | No |
| `driver.defaultDatastores` | Default list of OpenNebula datastore IDs or aliases used when StorageClasses do not override `datastoreIDs`. | `[]` | Conditional |
| `driver.datastoreSelectionPolicy` | Default datastore selection policy. Supported values: `least-used`, `ordered`, `autopilot`. | `"least-used"` | No |
| `driver.vmHotplugTimeoutSeconds` | Legacy alias for the base VM hotplug timeout. | `120` | No |
| `driver.vmHotplugTimeoutBaseSeconds` | Base VM hotplug timeout before size scaling is applied. | `120` | No |
| `driver.vmHotplugTimeoutPer100GiSeconds` | Additional timeout added for each 100 GiB bucket of actual disk size. | `60` | No |
| `driver.vmHotplugTimeoutMaxSeconds` | Maximum timeout cap for a single VM hotplug operation. | `900` | No |
| `driver.vmHotplugStuckVmCooldownSeconds` | Cooldown period applied after a VM stays stuck in hotplug through the full timeout. | `300` | No |
| `driver.nodeDeviceDiscoveryTimeoutSeconds` | Dedicated node-side device discovery timeout. This stays shorter than the controller hotplug budget so healthy fast-path retries happen quickly. | `30` | No |
| `driver.nodeExpand.verifyTimeoutSeconds` | Verification timeout; see the [node expansion contract](../../docs/node-expansion.md#verification-contract). | `120` | No |
| `driver.nodeExpand.retryIntervalSeconds` | Retry interval; see the [node expansion contract](../../docs/node-expansion.md#verification-contract). | `2` | No |
| `driver.nodeExpand.sizeToleranceBytes` | Legacy compatibility setting; see the [node expansion contract](../../docs/node-expansion.md#verification-contract). | See [values.yaml](./values.yaml). | No |
| `driver.nodeDeviceCache.enabled` | Enable node-local device cache and stable serial/by-id resolution. | `true` | No |
| `driver.nodeDeviceCache.ttlSeconds` | Cache TTL for confirmed device paths. | `600` | No |
| `driver.nodeDeviceCache.udevSettleTimeoutSeconds` | Timeout for `udevadm settle` before device rescan on miss. | `10` | No |
| `driver.nodeDeviceCache.rescanOnMissEnabled` | Allow SCSI host rescan when device resolution misses. | `true` | No |
| `driver.hotplugQueue.enabled` | Queue same-node hotplug work instead of failing fast on lock contention. | `true` | No |
| `driver.hotplugQueue.maxWaitSeconds` | Maximum time a queued hotplug request waits before failing. | `180` | No |
| `driver.hotplugQueue.ageBoostSeconds` | Time after which older queued work is promoted one priority class. | `30` | No |
| `driver.hotplugQueue.dedupeEnabled` | Coalesce duplicate queued hotplug requests for the same node, operation, and volume. | `true` | No |
| `driver.hotplugQueue.perItemWaitSeconds` | Extra wait budget added per active or queued request ahead of a new request. | `60` | No |
| `driver.hotplugQueue.maxWaitCapSeconds` | Upper bound for dynamic queue wait budgets. | `900` | No |
| `driver.hotplugQueue.maxActiveSeconds` | Maximum execution time for an active queued hotplug request before it is classified as timed out. | `900` | No |
| `driver.hotplugQueue.snapshotDebounceSeconds` | Debounce interval for hotplug queue ConfigMap snapshots during recovery churn. Empty queue snapshots bypass debounce; API writes run independently per node with two-second deadlines and up to five delayed retries. | `2` | No |
| `driver.hotplugDiagnostics.enabled` | Persist read-only OpenNebula HOTPLUG observations for support bundles, inventory status, and timeout diagnosis. | `true` | No |
| `driver.hotplugDiagnostics.stuckAfterSeconds` | HOTPLUG age after which an unchanged observation is classified as stuck. | `300` | No |
| `driver.hotplugDiagnostics.progressWindowSeconds` | Required unchanged observation window before a HOTPLUG VM is classified as stuck. | `60` | No |
| `driver.hotplugDiagnostics.recoveryMode` | Reserved recovery mode selector. Current implementation is read-only and never mutates OpenNebula state. | `"readOnly"` | No |
| `driver.nodeHotplugGuard.enabled` | Enable node-health-aware hotplug pause after repeated unhealthy-node hotplug failures. | `true` | No |
| `driver.nodeHotplugGuard.failureThreshold` | Unhealthy-node hotplug failures allowed before pausing all hotplug work for that node. | `2` | No |
| `driver.nodeHotplugGuard.requireKubernetesReady` | Require Kubernetes `NodeReady=True` before clearing a node hotplug pause. | `true` | No |
| `driver.nodeHotplugGuard.requireOpenNebulaReady` | Require the OpenNebula VM to be `RUNNING` before clearing a node hotplug pause. | `true` | No |
| `driver.localRestartOptimization.enabled` | Enable best-effort same-node restart reuse for opted-in local PVCs. | `true` | No |
| `driver.localRestartOptimization.detachGraceSeconds` | Default delayed-detach grace used for opted-in local PVCs. | `90` | No |
| `driver.localRestartOptimization.maxDetachGraceSeconds` | Upper bound for per-PVC delayed-detach overrides. | `300` | No |
| `driver.localRestartOptimization.requireNodeReady` | Require Kubernetes node and OpenNebula VM readiness before starting delayed detach. | `true` | No |
| `driver.maintenanceMode.releaseMinSeconds` | Minimum delay used when releasing ConfigMap-driven maintenance attachment holds after mode exit. | `300` | No |
| `driver.maintenanceMode.releaseMaxSeconds` | Maximum stagger delay used when releasing ConfigMap-driven maintenance attachment holds after mode exit. | `1800` | No |
| `driver.metadataDriftQuarantine.enabled` | Enable read-only OpenNebula image/VM metadata drift detection and temporary volume quarantine for local RWO attach/detach loops. | `true` | No |
| `driver.metadataDriftQuarantine.failureThreshold` | Matching metadata-drift failures required before the volume quarantine is active. | `2` | No |
| `driver.metadataDriftQuarantine.ttlSeconds` | Active quarantine duration after the threshold is reached. | `1800` | No |
| `driver.hostArtifactQuarantine.enabled` | Enable read-only quarantine when local `fs_lvm_ssh` attach failures indicate a stale host-side LV such as `lv-one-<vm>-<disk>`. | `true` | No |
| `driver.hostArtifactQuarantine.failureThreshold` | Matching host-artifact failures required before the VM/disk slot quarantine is active. | `1` | No |
| `driver.hostArtifactQuarantine.ttlSeconds` | Active host-artifact quarantine duration; after external repair, operators can also clear the matching `opennebula-csi-host-artifact-state` key to retry immediately. | `3600` | No |
| `driver.localDeviceRecovery.enabled` | Enable same-node attachment recovery after typed inspection proves metadata absence; attached disks require manual repair. | `true` | No |
| `driver.localDeviceRecovery.minAttempts` | Missing-device reports required from a node before recovery is eligible. | `3` | No |
| `driver.localDeviceRecovery.minAgeSeconds` | Minimum age of the first missing-device report before recovery is eligible. | `60` | No |
| `driver.localDeviceRecovery.intervalSeconds` | Controller leader scan interval for `opennebula-csi-node-device-state`. | `15` | No |
| `driver.localDeviceRecovery.cooldownSeconds` | Cooldown between failed recovery attempts for the same volume/node report. | `300` | No |
| `driver.localDeviceRecovery.maxAttemptsPerVolume` | Maximum same-node recovery attempts recorded per report before operator intervention is required. | `2` | No |
| `driver.localRWOStaleMountRecovery.activePodRecovery` | Allow experimental recovery of stale local RWO mounts while a pod target is still active. Requires `featureGates.localRWOStaleMountRecovery=true`. | `false` | No |
| `driver.localRWOStaleMountRecovery.maxAttempts` | Maximum recovery attempts persisted per local RWO volume session. | `3` | No |
| `driver.localRWOStaleMountRecovery.backoffSeconds` | Backoff after a failed local RWO stale-mount recovery attempt. | `10` | No |
| `driver.lastNodePreference.enabled` | Enable soft last-node preference injection for eligible local single-writer pods. | `true` | No |
| `driver.lastNodePreference.policy` | Last-node preference policy. `local-single-writer` is the supported `v0.4.7` policy. | `"local-single-writer"` | No |
| `driver.lastNodePreference.webhook.enabled` | Enable the mutating admission webhook service and configuration. | `true` | No |
| `driver.lastNodePreference.webhook.port` | HTTPS port exposed by the controller pod for webhook traffic. | `9443` | No |
| `driver.lastNodePreference.webhook.failurePolicy` | Admission webhook failure policy (`""` defaults to `Ignore` when `controller.replicaCount <= 1` and `Fail` when `> 1`; explicit `"Fail"` or `"Ignore"` overrides). | `""` | No |
| `driver.lastNodePreference.webhook.existingSecret.name` | Existing TLS Secret name (`ca.crt`, `tls.crt`, `tls.key`) for the webhook; skips auto-generation and `lookup` when set. | `""` | No |
| `driver.lastNodePreference.webhook.existingSecret.caBundle` | Base64-encoded CA bundle to embed in the webhook `clientConfig` when using `existingSecret.name`. | `""` | No |
| `driver.lastNodePreference.webhook.certManager.enabled` | Issue the webhook TLS Secret via a `cert-manager.io/v1` `Certificate` and inject CA via annotation. | `false` | No |
| `driver.lastNodePreference.webhook.certManager.issuerRef.kind` | cert-manager issuer kind (`Issuer` or `ClusterIssuer`). | `"Issuer"` | Conditional |
| `driver.lastNodePreference.webhook.certManager.issuerRef.name` | cert-manager issuer name (required when `certManager.enabled=true`). | `""` | Conditional |
| `driver.stuckAttachmentReconciler.enabled` | Enable conservative stale attachment reconciliation in the controller leader. | `true` | No |
| `driver.stuckAttachmentReconciler.intervalSeconds` | Reconciler scan interval. | `60` | No |
| `driver.stuckAttachmentReconciler.orphanGraceSeconds` | Grace before detaching orphan or divergent OpenNebula attachments. | `120` | No |
| `driver.stuckAttachmentReconciler.staleVolumeAttachmentGraceSeconds` | Grace before deleting a stale attached `VolumeAttachment`. | `90` | No |
| `driver.adaptiveTimeout.enabled` | Enable adaptive timeout recommendations from recent hotplug observations. | `true` | No |
| `driver.adaptiveTimeout.minSamples` | Minimum successful samples before adaptive tuning activates. | `8` | No |
| `driver.adaptiveTimeout.sampleWindow` | Rolling observation window size per operation/backend/size bucket. | `20` | No |
| `driver.adaptiveTimeout.p95MultiplierPercent` | Multiplier applied to observed p95 latency to form the recommendation. | `400` | No |
| `driver.adaptiveTimeout.maxSeconds` | Maximum adaptive timeout recommendation. | `1800` | No |
| `driver.kubeAPI.qps` | Default Kubernetes client QPS for driver-managed API clients. Component-specific `kubeAPI` values override this. | `20` | No |
| `driver.kubeAPI.burst` | Default Kubernetes client burst for driver-managed API clients. Component-specific `kubeAPI` values override this. | `40` | No |
| `driver.allowedDatastoreTypes` | Allowed backend types for provisioning. | `["local","ceph","cephfs"]` | No |
| `driver.extraArgs` | Extra CLI args appended to both controller and node driver containers. | `[]` | No |
| `driver.env` | Additional environment variables appended to both controller and node driver containers. | `[]` | No |

At least one datastore source must be configured through `driver.defaultDatastores` or StorageClass `parameters.datastoreIDs`.

With the Kubernetes runtime enabled, the driver reads system datastore topology from the live Node label `topology.opennebula.sparkaiur.io/system-ds`. Use `ONE_CSI_NODE_TOPOLOGY_SYSTEM_DS` only for standalone tests without a Kubernetes runtime or selected PVCs.

### Feature Gates

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `featureGates.compatibilityAwareSelection` | Enable compatibility-aware filtering for datastores such as `COMPATIBLE_SYS_DS`. | `true` | No |
| `featureGates.detachedDiskExpansion` | Legacy compatibility setting; see [current expansion restrictions](../../README.md#volume-expansion). | See [values.yaml](./values.yaml). | No |
| `featureGates.cephfsExpansion` | Enable CephFS dynamic subvolume expansion. Stable and enabled by default in `v0.4.3`. | `true` | No |
| `featureGates.cephfsSnapshots` | Enable CephFS snapshot RPC flows. | `false` | No |
| `featureGates.cephfsClones` | Enable CephFS PVC clone and snapshot restore flows. | `false` | No |
| `featureGates.cephfsSelfHealing` | Enable stale CephFS mount lazy-unmount/remount recovery in node stage. `NodeGetVolumeStats` still reports disconnected CephFS mounts as restage-needed errors because kubelet stats calls do not include remount credentials. | `false` | No |
| `featureGates.cephfsPersistentRecovery` | Persist node-local CephFS session state, scan for stale mounts after node-plugin restart, and enqueue async recovery when volume stats detect a stale CephFS mount. | `true` | No |
| `featureGates.cephfsKernelMounts` | Allow CephFS StorageClasses to request `cephfsMounter=kernel`. Host kernel CephFS client support is still required. | `false` | No |
| `featureGates.localRWOStaleMountRecovery` | Enable local RWO stale mount detection and recovery from persisted node-side disk sessions. Active-pod recovery also requires `driver.localRWOStaleMountRecovery.activePodRecovery=true`. | `false` | No |
| `featureGates.localRWOAutoProtection` | Enable protect-only inferred maintenance for local RWO volumes. When the last-good node is `NotReady`, `unschedulable`, or actively draining, cross-node publish is blocked and the webhook forces required affinity. This does not publish maintenance-ready keys or create/release maintenance holds. | `false` | No |
| `featureGates.topologyAccessibility` | Enable topology capability advertisement and disk `accessible_topology` handling. CephFS create, clone, and snapshot restore responses omit `accessible_topology`. | `true` | No |

The default node ServiceAccount grants `persistentvolumes` (`get, list`), `pods` (`list`), and `opennebuladatastores` (`get, list`) while keeping only point `get` on `persistentvolumeclaims`, enabling CephFS recovery, active-pod checks, and CR monitor lookup without `ONE_AUTH`. In environments using a custom restricted RBAC role that denies PV list, a healthy static CephFS session with a single PV identity is still permitted when kubelet paths and local mount ownership prove the operation, whereas a second PV alias or recovery still requires live PV and PVC binding verification.

`ONE_CSI_CEPHFS_STRICT_NODE_BINDING` defaults to off. When enabled in `node.extraEnv`, it requires live reciprocal bindings for CephFS stage, publish, and recovery even when the stage is healthy or CSI volume attributes omit the claim. The node ServiceAccount needs to list and get PVs and get PVCs across namespaces. An unreadable binding holds the operation. See the [hpldb rollout procedure](../../docs/opennebula-742-candidate.md#supervised-hpldb-rollout) for its required chart values.

### Controller

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `controller.replicaCount` | Number of controller replicas. | `1` | No |
| `controller.sidecarTimeoutSeconds` | CSI sidecar RPC timeout used for the provisioner, attacher, and resizer. Set this above the maximum hotplug timeout budget. | `960` | No |
| `controller.attacher.workerThreads` | `csi-attacher` worker concurrency. Tune down to reduce replay pressure or up to clear healthy backlog faster. | `10` | No |
| `controller.attacher.retryIntervalStartSeconds` | Initial `csi-attacher` retry backoff for failed work items. | `1` | No |
| `controller.attacher.retryIntervalMaxSeconds` | Maximum `csi-attacher` retry backoff for failed work items. | `300` | No |
| `controller.attacher.httpEndpointEnabled` | Enable the `csi-attacher` HTTP listener and `att-metrics` container port independently of `metrics.enabled`. Service/ServiceMonitor targets also require their metrics settings. Set `false` to disable the listener and its targets. | `true` | No |
| `controller.attacher.extraArgs` | Extra CLI args appended only to the `csi-attacher` sidecar. | `[]` | No |
| `controller.leaderElection.enabled` | Enable controller leader election lease coordination. | `true` | No |
| `controller.leaderElection.leaseName` | Controller lease object name. | `"opennebula-csi-controller"` | No |
| `controller.leaderElection.leaseNamespace` | Namespace for the controller leader-election Lease (empty uses the release namespace). | `""` | No |
| `controller.leaderElection.leaseDurationSeconds` | Leader-election lease duration passed to controller driver and all enabled controller sidecars (`csi-provisioner`, `csi-attacher`, `csi-resizer`, `csi-snapshotter`). | `45` | No |
| `controller.leaderElection.renewDeadlineSeconds` | Leader-election renew deadline passed to controller driver and all enabled controller sidecars. | `30` | No |
| `controller.leaderElection.retryPeriodSeconds` | Leader-election retry period passed to controller driver and all enabled controller sidecars. | `10` | No |
| `controller.podAnnotations` | Extra annotations for the controller pod template. | `{}` | No |
| `controller.resources` | Controller pod resource requests and limits. | `{}` | No |
| `controller.nodeSelector` | Node selector for the controller StatefulSet. | `{}` | No |
| `controller.tolerations` | Tolerations for the controller StatefulSet. | `[]` | No |
| `controller.affinity` | Affinity rules for the controller StatefulSet. | `{}` | No |
| `controller.extraArgs` | Extra CLI args appended only to the controller driver container. | `[]` | No |
| `controller.extraEnv` | Extra environment variables appended only to the controller driver container. | `[]` | No |
| `controller.kubeAPI.qps` | Kubernetes client QPS for the controller driver container. | `50` | No |
| `controller.kubeAPI.burst` | Kubernetes client burst for the controller driver container. | `100` | No |

### Inventory Controller

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `inventoryController.enabled` | Deploy the `inventory-controller` Deployment and namespace-scoped + cluster-scoped RBAC. | `false` | No |
| `inventoryController.namespace` | Namespace used for inventory validation PVCs/Jobs (empty uses the release namespace). | `""` | No |
| `inventoryController.replicaCount` | Number of `inventory-controller` replicas. | `1` | No |
| `inventoryController.logLevel` | klog verbosity (`--v`) for `inventory-controller`. | `3` | No |
| `inventoryController.authorityMode` | Inventory datastore authority mode (`strict` or fallback). | `"strict"` | No |
| `inventoryController.leaderElectionID` | Lease name used by `inventory-controller` leader election in the release namespace. | `"opennebula-csi-inventory-controller"` | No |
| `inventoryController.resyncSeconds.datastores` | OpenNebula datastore inventory resync interval (seconds). | `60` | No |
| `inventoryController.resyncSeconds.nodes` | OpenNebula node inventory resync interval (seconds). | `30` | No |
| `inventoryController.validation.enabled` | Enable datastore benchmark/validation Run handling. | `true` | No |
| `inventoryController.validation.defaultImage` | Default container image for fio validation Jobs. | `"alpine:3.22"` | No |
| `inventoryController.validation.profiles` | Built-in `smoke`, `throughput`, and `latency` fio benchmark profile definitions. | See [values.yaml](./values.yaml) | No |
| `inventoryController.podAnnotations` | Extra annotations for the `inventory-controller` pod template. | `{}` | No |
| `inventoryController.resources` | Container resource requests and limits for `inventory-controller`. | `{}` | No |
| `inventoryController.nodeSelector` | Node selector for the `inventory-controller` Deployment. | `{}` | No |
| `inventoryController.tolerations` | Tolerations for the `inventory-controller` Deployment. | `[]` | No |
| `inventoryController.affinity` | Affinity rules for the `inventory-controller` Deployment. | `{}` | No |
| `inventoryController.extraArgs` | Extra CLI args appended to `inventory-controller`. | `[]` | No |
| `inventoryController.extraEnv` | Extra environment variables appended to `inventory-controller`. | `[]` | No |
| `inventoryController.kubeAPI.qps` | Kubernetes client QPS for `inventory-controller`. | `20` | No |
| `inventoryController.kubeAPI.burst` | Kubernetes client burst for `inventory-controller`. | `40` | No |

### Node

Node replacement follows the [supervised upgrade procedure](../../docs/opennebula-74-upgrade.md); the chart does not automatically replace existing node pods.

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `node.podAnnotations` | Extra annotations for the node DaemonSet pod template. | `{}` | No |
| `node.resources` | Node pod resource requests and limits. | `{}` | No |
| `node.nodeSelector` | Node selector for the node DaemonSet. | `{}` | No |
| `node.tolerations` | Tolerations for the node DaemonSet. | `[{"operator":"Exists"}]` | No |
| `node.affinity` | Affinity rules for the node DaemonSet. | `{}` | No |
| `node.extraArgs` | Extra CLI args appended only to the node driver container. | `[]` | No |
| `node.requireTopology` | Require a live system datastore label for NodeGetInfo when topology is enabled. Set this to `true` with `featureGates.topologyAccessibility: true` for the supervised hpldb RC1 rollout. | `false` | No |
| `node.extraEnv` | Extra environment variables appended only to the node driver container. | `[]` | No |
| `node.kubeAPI.qps` | Kubernetes client QPS for the node driver container. | `20` | No |
| `node.kubeAPI.burst` | Kubernetes client burst for the node driver container. | `40` | No |

### Metrics

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `metrics.enabled` | Enable sidecar metrics ports and metrics Services. | `true` | No |
| `metrics.path` | HTTP path used by ServiceMonitors for driver-native metrics. | `"/metrics"` | No |
| `metrics.driver.enabled` | Expose driver-native metrics server from controller and node pods. | `true` | No |
| `metrics.driver.port` | Driver-native metrics container and Service port. | `9810` | No |
| `metrics.controller.service.annotations` | Extra annotations for the controller metrics Service. | `{}` | No |
| `metrics.controller.service.labels` | Extra labels for the controller metrics Service. | `{}` | No |
| `metrics.controller.serviceMonitor.enabled` | Create a Prometheus Operator ServiceMonitor for controller metrics. | `false` | No |
| `metrics.controller.serviceMonitor.namespace` | Namespace for the controller ServiceMonitor. Empty means release namespace. | `""` | No |
| `metrics.controller.serviceMonitor.interval` | Scrape interval for the controller ServiceMonitor. | `"30s"` | No |
| `metrics.controller.serviceMonitor.scrapeTimeout` | Scrape timeout for the controller ServiceMonitor. | `"10s"` | No |
| `metrics.controller.serviceMonitor.labels` | Extra labels for the controller ServiceMonitor. | `{}` | No |
| `metrics.controller.serviceMonitor.annotations` | Extra annotations for the controller ServiceMonitor. | `{}` | No |
| `metrics.node.service.annotations` | Extra annotations for the node metrics Service. | `{}` | No |
| `metrics.node.service.labels` | Extra labels for the node metrics Service. | `{}` | No |
| `metrics.node.serviceMonitor.enabled` | Create a Prometheus Operator ServiceMonitor for node metrics. | `false` | No |
| `metrics.node.serviceMonitor.namespace` | Namespace for the node ServiceMonitor. Empty means release namespace. | `""` | No |
| `metrics.node.serviceMonitor.interval` | Scrape interval for the node ServiceMonitor. | `"30s"` | No |
| `metrics.node.serviceMonitor.scrapeTimeout` | Scrape timeout for the node ServiceMonitor. | `"10s"` | No |
| `metrics.node.serviceMonitor.labels` | Extra labels for the node ServiceMonitor. | `{}` | No |
| `metrics.node.serviceMonitor.annotations` | Extra annotations for the node ServiceMonitor. | `{}` | No |
| `metrics.ports.provisioner` | `csi-provisioner` metrics port. | `8685` | No |
| `metrics.ports.attacher` | `csi-attacher` metrics port. | `8686` | No |
| `metrics.ports.resizer` | `csi-resizer` metrics port. | `8687` | No |
| `metrics.ports.registrar` | `csi-node-driver-registrar` metrics port. | `8688` | No |

### Sentry

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `sentry.enabled` | Enable optional Sentry error, panic, tracing, and structured log reporting across controller, node, and inventory-controller pods. | `false` | No |
| `sentry.dsn` | Inline Sentry DSN when `sentry.existingSecret.name` is empty. Prefer `sentry.existingSecret.name` in production. | `""` | Conditional |
| `sentry.existingSecret.name` | Existing Kubernetes Secret containing the Sentry DSN; takes precedence over `sentry.dsn`. | `""` | Conditional |
| `sentry.existingSecret.key` | Secret key inside `sentry.existingSecret.name` used for `ONE_CSI_SENTRY_DSN`. | `"SENTRY_DSN"` | No |
| `sentry.environment` | Sentry environment name (`ONE_CSI_SENTRY_ENVIRONMENT`). | `""` | No |
| `sentry.cluster` | Cluster identifier tag attached to Sentry events and logs (`ONE_CSI_SENTRY_CLUSTER`). | `""` | No |
| `sentry.release` | Release override (`ONE_CSI_SENTRY_RELEASE`). | `""` | No |
| `sentry.sampleRate` | Error event sample rate in `[0.0, 1.0]` (`ONE_CSI_SENTRY_SAMPLE_RATE`). | `"1.0"` | No |
| `sentry.tracesSampleRate` | Performance tracing sample rate in `[0.0, 1.0]` (`ONE_CSI_SENTRY_TRACES_SAMPLE_RATE`). | `"0.1"` | No |
| `sentry.logsEnabled` | Enable structured Sentry logger emission (`ONE_CSI_SENTRY_LOGS_ENABLED`). | `true` | No |

### Inventory Datastore Status

For the meaning of datastore display values and provider prerequisite conditions when `inventoryController.enabled=true`, see [inventory datastore status](../../README.md#inventory-datastore-status).

### Inventory Operator Controls

- `OpenNebulaDatastore.spec.maintenanceMode=true` blocks new provisioning for that datastore while leaving attach, detach, and expand for existing volumes alone
- Validation and provisioning stop admitting new work once their final live inventory check observes maintenance or datastore deletion. Allow already admitted validation and provisioning to drain before treating the datastore as quiescent for maintenance or removal. The final inventory read and the subsequent Job, PVC, Run or provider write are separate operations. A hold can land between them. Confirm the absence of in-flight writes and outstanding or retrying work before maintenance or removal.
- `OpenNebulaDatastore.status.storageClassDetails` surfaces StorageClass binding and expansion risks, including local `Immediate` warnings
- `OpenNebulaNode.status.displayState`, `systemDatastoreDisplay`, and hotplug fields make incident triage easier from `kubectl get opennebulanodes`

### Inventory Validation Profiles

The chart now ships reusable manual validation profiles under `inventoryController.validation.profiles`:

- `smoke`
- `throughput`
- `latency`

These are defaults for manual runs. They do not enable scheduled validation.

Inventory keeps the fio start receipt on the PVC so cleanup can verify the original PV and OpenNebula image even after Job deletion. Bound claims with missing or conflicting start evidence remain for operator review.

For RC4 manual validation runs, a Job and PVC can survive even if the controller never recorded the run start. When inventory cannot tie the pair to the run, it retains both resources and waits for operator verification. Use the exact Job and PVC named in the status message to check the run nonce, object UIDs, timestamps, Pod ownership, and bound PV identity against the original run records. Confirm the prior workload has stopped and resolve custody of the retained resources before starting a new nonce.

To trigger a one-shot datastore benchmark, create an `OpenNebulaDatastoreBenchmarkRun` with an explicit `spec.datastoreID`. Set it to `0` to select datastore zero. For `metadata.name: auto`, inventory creates a concrete Run named `ds-<id>-<request-key>` and records the child UID before removing the original request. The child starts fio after the validation checks below pass. The key is stable for that request UID and generation, so a metadata-only edit or an ambiguous create response reuses the same concrete Run. Deleting the recorded child cancels any pending replay of the same request generation. Existing concrete Run names remain valid.

Benchmark defaults:

- direct benchmark Runs and `auto` requests use the same [claim template defaults](../../pkg/inventory/apis/storageprovider/v1alpha1/types.go). Omitted size uses the profile default, such as `8Gi` for `throughput`. Omitted access modes use the applicable profile and backend defaults
- select a StorageClass with a single explicit `datastoreIDs` value equal to the benchmark datastore ID. For both manual datastore validation and benchmark Runs, the claim must be bound and its PV must identify the same backing datastore before fio starts. New validation claims require an `Immediate` class. The controller waits for a suitable class before creating a claim. An already-bound claim can pass with either binding mode. Missing or conflicting backing evidence leaves the run waiting and preserves its resources
- when a benchmark Run omits `spec.storageClassName`, inventory selects an eligible `Immediate` class for that datastore. If none exists, the Run reports the missing class and waits for an eligible class or an explicit selection
- CSI verifies inventory-created validation claims using the chart provisioner's claim metadata and `pvc-<UID>` volume name. The controller and inventory controller must use the same configured inventory namespace. Before provisioning, CSI checks the marked datastore and the exact claim association with the current benchmark generation or manual validation nonce. Ordinary claims with similar names use normal provisioning. Existing bound claims continue to use the PVC/PV backing check
- When `inventoryController.enabled` is true, the CSI controller service account can GET benchmark Runs by name to verify the current request attributed to the PVC. Kubernetes returns the full object, including the benchmark spec and any stored `status.failureLog`. The driver uses the Run's identity, generation, deletion state, `spec.datastoreID`, and claim template fields `spec.storageClassName`, `spec.size`, `spec.accessModes`, and `spec.profile`. A metadata-only GET would omit the required spec fields. This rule grants no benchmark list, watch, or mutation access and no Pod log access.
- eligible disk datastores default validation PVC access mode to `ReadWriteOnce`
- benchmark Jobs default `activeDeadlineSeconds` to `900`
- the p99 limit uses the maximum completion p99 reported across all active read and write directions in all fio jobs. A missing p99 for an active direction fails the limit. New summaries label the stored read latency as `first-job read p99`. A dash means the first job reported no read p99. Older summaries retain their original p99 display.
- terminal benchmark runs clean up Jobs bound to their controlling Run UID
- the shipped inventory ServiceAccount can create PVCs. When PVC deletion is forbidden, an authorized operator must perform cleanup. Benchmark Runs report `Cleanup pending`. Validation PVCs are retained across parent deletion. Before benchmark or manual cleanup, verify the exact claim UID, the `validation-request` annotation (request kind, name, UID and generation or manual nonce), the datastore and backing, and the absence of consumers
- a Run keeps its finalizer and waits to advance to a new generation until cleanup is confirmed. Other Runs continue independently. Resources with unverified ownership require operator investigation
- RC1 stops new or resumed inventory-generated CephFS benchmark and manual fio. Inventory reports CephFS as ineligible and preflight reports `inventory-fio-disabled` for CephFS StorageClasses. Ordinary CephFS workloads, recovery qualification and eligible disk validation, including Ceph RBD, remain supported. Keep blocked CephFS Jobs, claims and backing for operator review. The [hpldb preactivation check](../../docs/opennebula-742-candidate.md#supervised-hpldb-rollout) requires stopping RC3 inventory starts and verifying existing Job, Pod and mount quiescence before applying RC1. Reopening inventory fio requires an approved Ceph metadata read identity, claim-specific ownership that survives interrupted provisioning, and proof of the actual mount source and subvolume root before writing or reclaiming.
- A CephFS PV that still references a possible validation PVC in the configured inventory namespace is held if the original claim cannot be verified. This includes missing, replaced, unreadable, or ambiguous claims. Keep the PV and backing in operator custody until attribution is established. On a node with PV and PVC read authority, a Released static Retain alias can leave the local recovery set when the session preserves its exact ordinary PV/PVC binding and confirms owned cleanup and durable unpublish intent for each affected local target. Active aliases still require live binding proof. The controller cannot use node-local evidence and continues to hold unverifiable claims during controller publish and reclaim. Preserve ambiguous backing and its original volume and claim evidence for operator review.
- Inventory retains historical Jobs and claims when it cannot verify the actual fio invocation and backing. RC4 shell commands using a preexisting filename cannot prove the target was free of symlinks. Inventory leaves previously recorded results in place and excludes results explicitly marked historical from current datastore metrics and automatic reclaim. Terminal results from earlier versions that meet the existing selection rules can still appear in dashboards and status metrics. Confirm any new RC1 execution against its own run record.
- Manual validation and benchmark fio data always use a fresh private directory created on the verified PVC at `/data`. On ordinary exit the workload attempts to remove its own directory. Cleanup errors fail the Job if fio succeeded and preserve the fio exit status if fio failed. A cleanup error or hard interruption can leave that directory behind on a retained PVC. The workload never sweeps older directories. The controller manages the target and JSON output format. Attribution checks the observed Job and Pod invocation and mounts. It assumes a trusted fio image and container runtime.
- `fioArgs` accepts `--option=value` or separate `--option` and `value` tokens, up to 64 tokens. Supported tuning options are `name`, `rw`, `bs`, `size`, `filesize`, `iodepth`, `runtime`, `ramp_time`, `numjobs`, `nrfiles`, `rwmixread`, `direct`, `time_based`, `group_reporting`, `rate`, `rate_iops`, `fsync`, `fdatasync`, and the built-in file engines `sync`, `psync`, `vsync`, `pvsync`, `libaio`, `io_uring`, and `mmap` via `ioengine`. Unspecified tuning keeps its defaults. The old profile literals `--filename=/data/validation.bin` and `--directory=/data` are accepted for compatibility and use the managed directory.
- Other target options, external job files, shell fragments, and unsupported arguments produce an inventory status error before a claim or Job is created.

```bash
kubectl apply -f - <<EOF
apiVersion: storageprovider.opennebula.sparkaiur.io/v1alpha1
kind: OpenNebulaDatastoreBenchmarkRun
metadata:
  name: auto
spec:
  datastoreID: 1
  storageClassName: opennebula-default-rwo
  size: 1Gi
  accessModes:
    - ReadWriteOnce
  activeDeadlineSeconds: 900
  fioArgs:
    - --name=smoke
    - --rw=randrw
    - --bs=4k
    - --iodepth=8
    - --runtime=30
    - --time_based=1
EOF
```

Check the run and the resulting datastore metrics with:

```bash
kubectl get opennebuladatastorebenchmarkruns -o wide
kubectl get opennebuladatastores -o wide
```

### Operator Commands

The driver image includes cluster-operator modes that work well with a kubeconfig or in-cluster execution:

- `--mode=driver` (default): runs CSI controller or node plugin (`--nodeid` controls mode; `--maxVolumesPerNode` caps volumes reported by `NodeGetInfo`)
- `--mode=preflight`: validates OpenNebula API, datastores, secret refs, pending StorageClasses, and CRD prerequisites
- `--mode=storageclass-reconcile`: reconciles chart-managed StorageClasses
- `--mode=inventory-controller`: reconciles `OpenNebulaDatastore`, `OpenNebulaNode`, and benchmark Run custom resources
- [`--mode=inventory-validate`](../../README.md#cli-and-operator-commands)
  - accepts `--access-modes=ReadWriteOnce` or `--access-modes=ReadWriteMany` when the benchmark PVC mode must be explicit
- `--mode=support-bundle`
  - emits a JSON support bundle with inventory, hotplug, local-device recovery, durable `volumeHistory`, active `volumeRepairState`, `volumeDemand`, `lastNodeProtection`, controller pod age/restart diagnostics, node-local disk sessions when readable, queue reason summaries, StorageClass, volume-health, VolumeAttachment, and event data
- `--mode=local-disk-sessions`
  - emits sanitized node-local local-disk session state with stage path, published targets, last healthy identity, pending confirmation state, expected target/serial, and recovery metadata
- `--mode=local-disk-reprobe`
  - reprobes and optionally cleans up stale node-local disk stage state (`--volume-id`, `--allow-published-reprobe`)
- `--mode=hotplug-diagnose`
  - reports per-node hotplug queue diagnostics (`--hotplug-node`)
- `--mode=volume-health`
  - emits focused JSON diagnostics for a volume selected by `--volume-id`, `--pv`, or `--pvc namespace/name`
- `--mode=sentry-test`
  - sends a tagged verification event using `ONE_CSI_SENTRY_*` and prints only the resulting Sentry event ID to stdout (exits non-zero when Sentry is disabled or delivery fails)

### Preflight

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `preflight.enabled` | Create the optional preflight Job. | `false` | No |
| `preflight.failReleaseOnError` | Add Helm hook annotations so failed preflight blocks the release. | `true` | No |
| `preflight.image.repository` | Override image repository for the preflight Job. Empty falls back to `image.repository`. | `""` | No |
| `preflight.image.tag` | Override image tag for the preflight Job. Empty falls back to `image.tag`. | `""` | No |
| `preflight.image.digest` | Pin the preflight image when a repository or tag override is set. Mandatory preflight also accepts a digest-only override against `image.repository`, subject to the controller image check. Advisory preflight with only a digest override inherits the full main image reference. | unset | No |
| `preflight.datastores` | Datastore identifiers checked by preflight. | `[]` | No |
| `preflight.localImmediateBindingPolicy` | Policy for local-backed StorageClasses using `Immediate` binding during preflight. Supported values: `warn`, `fail`. | `"warn"` | No |
| `preflight.nodeStageSecretRefs` | `namespace/name` secret refs validated for CephFS node stage. | `[]` | Conditional |
| `preflight.provisionerSecretRefs` | `namespace/name` secret refs validated for CephFS provisioning. | `[]` | Conditional |

Mandatory preflight inherits the controller driver image by default so the StorageClass audit uses the same image-provided datastore defaults. A `preflight.image` override must render the same image reference or pin the same `sha256:` digest with 64 lowercase hexadecimal characters. Advisory preflight supports independent image overrides.

The image used for mandatory preflight must support `--preflight-require-pending-storageclasses`. An older image exits during flag parsing and blocks the release. A supported image fails the check if the pending StorageClass input is missing or violates the projection contract. The driver reads the pending input only when the flag is set.

`preflight.nodeStageSecretRefs` and `preflight.provisionerSecretRefs` are only needed when validating CephFS secret wiring.
For local-backed classes, preflight now checks `volumeBindingMode` and warns by default if `Immediate` is used instead of `WaitForFirstConsumer`.

`preflight.datastores` selects datastores for the feasibility check. When the list is empty, feasibility uses the shared driver defaults. The mandatory StorageClass audit uses each class's datastore selectors and falls back to the effective controller defaults. With `preflight.localImmediateBindingPolicy=fail`, mandatory preflight can reject existing local `Immediate` classes that older charts misclassified.

The mandatory StorageClass audit uses the controller's effective settings for `ONE_CSI_DEFAULT_DATASTORES`, `ONE_CSI_ALLOWED_DATASTORE_TYPES`, and `ONE_CSI_DATASTORE_SELECTION_POLICY`. The Job passes `controller.extraEnv` overrides to the audit under three generated `ONE_CSI_PREFLIGHT_CENSUS_*` names. Mandatory preflight reserves those names in `driver.env` and `controller.extraEnv`. A missing optional key leaves the preceding value in effect. An empty override uses the same configuration file or built-in fallback as the controller.

Mandatory preflight requires the controller and hook to share `ONE_XMLRPC`, `ONE_AUTH`, and `ONE_CSI_CEPH_BRIDGE_IDENTITIES`. Configure these through `oneApiEndpoint`, `credentials`, `driver.cephBridgeIdentities`, or a shared `driver.env` entry. An explicit `controller.extraEnv` entry must match the effective shared entry structurally. Duplicate overrides and Pod-dependent values fail the mandatory render. Use shared literals or references to the same Secret or ConfigMap key.

With mandatory preflight enabled, use literals without variable expansion or `valueFrom` references to a single ConfigMap or Secret key in the workload namespace for these three variables in `driver.env` and `controller.extraEnv`. A literal can include `valueFrom: null`, and a key reference can include `value: null` or additional null source fields. For Pod-dependent values, set `driver.defaultDatastores`, `driver.allowedDatastoreTypes`, or `driver.datastoreSelectionPolicy` directly instead. An unsupported policy fails the mandatory check that uses it. If a live or pending CSI StorageClass has unresolved provisioning datastores or an unsupported policy, `storageclass_datastore_resolution` fails independently of the local binding policy.

When `preflight.enabled=true`, the ClusterRole grants `get` and `list` on StorageClasses, CSIDrivers and CRDs. A revision-named Role and RoleBinding in each referenced namespace grant `get` on exactly the referenced Secret names. Helm trims each namespace and name and grants access only for pairs of nonempty strings. The Job still receives malformed references and can fail validation at runtime. Datastore checks include provider-enabled state.

With `preflight.failReleaseOnError=true`, the hook requires `credentials.existingSecret.name` and the referenced CephFS Secrets to exist before installation. See [failed-hook retention](../../docs/ceph-bridge-identities.md#failed-hook-retention) for grant lifetimes.

On install and upgrade, mandatory preflight audits pending chart StorageClasses for the local `Immediate` policy and CephFS kernel prerequisites. The Job passes the audited fields in `ONE_CSI_PREFLIGHT_PENDING_STORAGECLASSES`, with presence markers for CSI Secret references. A live class with the same name takes precedence even when the chart proposes a change to that class. Preflight identifies pending classes in its report.

Helm fails mandatory preflight rendering if the encoded pending StorageClass data exceeds 96 KiB (98,304 bytes) after dollar escaping. The error reports the encoded size and limit. To fit the limit, reduce the number of classes in the release or shorten the audited parameters.

With `preflight.failReleaseOnError=false`, consult [advisory preflight grant lifetimes](../../docs/ceph-bridge-identities.md#failed-hook-retention) for namespace requirements and superseded Job failures. For leftover grants, including legacy cluster-wide or restored grants, follow the [preflight grant cleanup procedure](../../docs/ceph-bridge-identities.md#preflight-grant-cleanup).

### Snapshotter

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `snapshotter.enabled` | Deploy the `csi-snapshotter` sidecar in the controller pod. | `true` | No |
| `snapshotter.image` | Legacy image override; empty selects `sidecarImages.snapshotter`. See the [upgrade runbook](../../docs/opennebula-74-upgrade.md) for promotion constraints. | `""` | No |
| `snapshotter.extraArgs` | Additional args for the snapshotter sidecar. | `[]` | No |

The sidecar requires snapshot CRDs. Enabling it does not change the driver's [snapshot support contract](../../README.md#snapshots-and-clones).

### StorageClasses

`storageClasses` is an array. Each item renders one `StorageClass`.

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `storageClasses[].name` | StorageClass name. | none | Yes |
| `storageClasses[].annotations` | Extra annotations on the StorageClass. | none | No |
| `storageClasses[].labels` | Extra labels on the StorageClass. | none | No |
| `storageClasses[].reclaimPolicy` | StorageClass reclaim policy. | none | Conditional |
| `storageClasses[].allowVolumeExpansion` | Whether PVC resize is allowed for that StorageClass. | none | No |
| `storageClasses[].mountOptions` | StorageClass mount options. | none | No |
| `storageClasses[].volumeBindingMode` | StorageClass binding mode. | none | No |
| `storageClasses[].allowedTopologies` | Optional Kubernetes StorageClass topology selector. Use this to pre-filter local/LVM classes to compatible `topology.opennebula.sparkaiur.io/system-ds` values. | none | No |
| `storageClasses[].parameters` | Driver parameters injected into the StorageClass. | none | No |

Rendered StorageClasses carry fingerprints in `storage-provider.opennebula.sparkaiur.io/*` annotations. The optional `storageClassReconcile` pre-upgrade hook recreates existing chart-owned classes when their desired spec hash changes, provided the live spec still matches the previously applied hash. The hash covers the fields in [storageClassSpecHash](../../pkg/csi/driver/storageclass_reconcile.go), including mutable settings such as expansion and mount options.

The hook Job runs as its own revision-named ServiceAccount. It may get, update and delete only the configured `storageClasses[]` names and get only its own input ConfigMap in the Job's namespace. It may also create StorageClasses because Kubernetes cannot scope create by name. See [reconcile identity cleanup](../../docs/ceph-bridge-identities.md#reconcile-identity-cleanup) for hook ordering and retention. Before retrying a failed upgrade, see [hook authorization failures](../../docs/ceph-bridge-identities.md#hook-authorization-failures) for checks and the effects of a later mandatory preflight failure.

The hook requires both `storageClassReconcile.enabled` and a nonempty `storageClasses` list to render. The always-running controller keeps only `get`, `list` and `watch` on StorageClasses for the provisioner sidecar and read-only diagnostics, and the node plugin keeps only the cross-namespace `get` on PersistentVolumeClaims that its runtime uses.

With `adoptUnannotated` enabled, a legacy class is eligible for adoption when its live spec exactly matches the desired spec and it has no CSI ownership or hash annotations. Both adoption and recreation require live Helm ownership metadata to be absent or complete and exact. A complete claim has `app.kubernetes.io/managed-by: Helm` and `meta.helm.sh/release-name` and `meta.helm.sh/release-namespace` matching the actual Helm release. The instance label is informational. `namespaceOverride` still determines the CSI release namespace.

The chart sets the reserved Helm ownership label and annotations in the reconcile payload from the actual release. A manual payload must supply the CSI release name and namespace. With `helmReleaseNamespace` set, desired Helm ownership metadata must be absent or a complete, exact claim. If the live class has a Helm claim, the replacement must carry the identical claim before reconcile can delete the live class. Invalid desired ownership or loss of a live Helm claim blocks the write regardless of `manualMutationPolicy`. A retained payload without `helmReleaseNamespace` ignores desired Helm ownership metadata. It creates or recreates classes with CSI ownership only, and adoption adds only CSI annotations. A live Helm claim still blocks adoption or recreation with that payload.

Ineligible unowned classes, missing applied hashes, manual spec changes, and live ownership conflicts fail the hook under `manualMutationPolicy: fail`. The `skip` policy leaves those classes untouched by the hook. Helm still applies its own ownership and immutability checks during the upgrade. The hook changes only StorageClass objects.

The Job passes `--storageclass-reconcile-create-missing=false` and reports missing classes as `deferred`. Helm creates them after the hook completes. The manual `--mode=storageclass-reconcile` CLI creates missing classes by default and accepts the same flag to skip creation. The hook image, including a `storageClassReconcile.image` override, must support the flag. Older builds exit during flag parsing, before reconciliation starts.

Both the pre-upgrade hook and manual CLI block adoption or deletion of an already terminating StorageClass and preserve unchanged and skipped results. Deletion requires the verified UID and resourceVersion as API preconditions. Any delete error, including `NotFound`, stops reconciliation before recreation. After an accepted delete, only a fresh read returning `NotFound` permits recreation.

For reconcile Job and input ConfigMap naming and retention, see the [failed-hook retention contract](../../docs/ceph-bridge-identities.md#failed-hook-retention).

| Parameter | Description | Default | Required |
| --- | --- | --- | --- |
| `storageClassReconcile.enabled` | Enable the pre-upgrade StorageClass fingerprint/recreate hook when `storageClasses[]` is non-empty. | `false` | No |
| `storageClassReconcile.manualMutationPolicy` | Hook policy for unowned classes, missing applied hashes, or manual spec changes; `fail` or `skip`. | `fail` | No |
| `storageClassReconcile.adoptUnannotated` | Adopt exact-match legacy StorageClasses with absent CSI ownership and hash annotations and absent or matching Helm ownership. | `true` | No |
| `storageClassReconcile.image.repository` | Override image repository for the reconcile hook. Empty falls back to `image.repository`. | `""` | No |
| `storageClassReconcile.image.tag` | Override image tag for the reconcile hook. Empty falls back to `image.tag`. | `""` | No |
| `storageClassReconcile.image.digest` | Digest for an explicitly overridden repository or tag. Without either override, the hook uses the main `image` configuration, including its digest. | unset | No |

Common `storageClasses[].parameters` used by this driver:

- `datastoreIDs`
- `datastoreSelectionPolicy`
- `fsType`
- `sharedFilesystemPath`
- `sharedFilesystemSubvolumeGroup`
- `cephfsMounter`
- `csi.storage.k8s.io/provisioner-secret-name`
- `csi.storage.k8s.io/provisioner-secret-namespace`
- `csi.storage.k8s.io/node-stage-secret-name`
- `csi.storage.k8s.io/node-stage-secret-namespace`
- OpenNebula disk tuning keys such as `cache`, `driver`, `io`, `devPrefix` (defaults to `"sd"` on newly provisioned block volumes via `CreateVolume` and `VolumeContext`), `discard` (`"unmap"` or `"ignore"`), and `virtioBLKQueues` (`"vd"` disks only; SCSI multi-queue is configured at the VM level via `FEATURES=[VIRTIO_SCSI_QUEUES="auto"]`)

### Disk Bus (`virtio-scsi`) & `q35` VM Prerequisites

New block volumes default to `devPrefix: "sd"` (`virtio-scsi`) so all attached CSI disks share a single SCSI controller (up to 256 targets/LUNs) instead of consuming one `pcie-root-port` per disk on QEMU/KVM `q35` VMs.

On `MACHINE = "q35"` OpenNebula VMs, `DEV_PREFIX = "sd"` requires the VM template to declare `OS/SD_DISK_BUS = "scsi"`:

```ini
CPU_MODEL = [ MODEL = "host-passthrough" ]
GRAPHICS = [ LISTEN = "0.0.0.0", PORT = "<vm-vnc-port>", TYPE = "VNC" ]
OS = [ ARCH = "x86_64", MACHINE = "q35", SD_DISK_BUS = "scsi", UUID = "<vm-uuid>" ]
FEATURES = [ GUEST_AGENT = "YES", VIRTIO_SCSI_QUEUES = "auto" ]
```

Without `OS/SD_DISK_BUS = "scsi"` (including VMs with omitted `OS/MACHINE`, which OpenNebula 7.4.2 cold-boots as `q35`), OpenNebula/libvirt falls back to the 6-port `q35` SATA/AHCI controller even if a `<controller type='scsi' model='virtio-scsi'/>` is injected in `RAW`. Existing VMs must be powered off (`onevm poweroff`), updated via `onevm updateconf` (preserving `CPU_MODEL`, `GRAPHICS`, `OS`, and `FEATURES` together because `one.vm.updateconf` replaces the updatable template subset), and resumed (`onevm resume`) so libvirt materializes the `virtio-scsi` controller before scheduling `sd*` volumes.

`parameters.discard: "unmap"` configures hypervisor `DISCARD="unmap"` pass-through during `vm.diskattach`. To reclaim freed space inside Ceph RBD from the guest filesystem as well, also set `mountOptions: ["discard"]` on the `StorageClass` or run periodic guest `fstrim`.

Controller behavior is controlled via `driver.diskBus.*` (`values.yaml`) and surfaced on `OpenNebulaNode.status.opennebula` (`machine`, `sdDiskBus`, `virtioSCSIQueues`, `virtioSCSIReady`) and `VirtioSCSIReady` conditions, as well as the `vm_virtio_scsi_readiness` preflight check. See the [virtio-scsi VM preparation and migration guide](../../docs/virtio-scsi-vm-preparation.md) for the rolling VM update procedure and migration notes:

| Parameter | Description | Default |
| --- | --- | --- |
| `driver.diskBus.defaultDevPrefix` | Default `devPrefix` when omitted by a StorageClass (new `CreateVolume` defaults to `"sd"` when unset; existing PVs with empty `devPrefix` stay compatible unless set). | `""` |
| `driver.diskBus.q35SCSIGuardMode` | Guard when attaching `sd*` to a `q35` VM missing `OS/SD_DISK_BUS="scsi"`: `warn`, `strict` (`FailedPrecondition`), or `off`. | `"warn"` |
| `driver.diskBus.virtioSCSIMigrationOverride` | Opt-in attach override that migrates `vd`/empty PV attachments to `sd` and updates OpenNebula image `DEV_PREFIX="sd"` when the target VM already exposes `virtio-scsi`. | `false` |

### Required Values by Scenario

| Scenario | Minimum required values |
| --- | --- |
| Basic disk-backed install | `oneApiEndpoint` plus either `credentials.existingSecret.name` or `credentials.inlineAuth` |
| Default provisioning without StorageClass overrides | `driver.defaultDatastores` |
| StorageClass-managed provisioning | `storageClasses[].name` plus `storageClasses[].parameters.datastoreIDs` or `driver.defaultDatastores` |
| CephFS filesystem provisioning | CephFS datastore IDs, StorageClass secret refs, Kubernetes Secrets with `adminID/adminKey` and `userID/userKey` |
| Topology accessibility | See [topology requirements](../../README.md#topology-accessibility). |
| Detached disk expansion | See [current expansion restrictions](../../README.md#volume-expansion) |
| CephFS expansion | Enabled by default |
| CephFS snapshots alpha | `featureGates.cephfsSnapshots=true` |
| CephFS clones alpha | `featureGates.cephfsClones=true` |

## Useful Commands

Render locally:

```bash
helm template opennebula-csi ./helm/opennebula-csi \
  --set credentials.existingSecret.name=opennebula-csi-auth
```

Lint locally:

```bash
helm lint ./helm/opennebula-csi \
  --set credentials.existingSecret.name=opennebula-csi-auth
```

Upgrade with a values file:

```bash
helm upgrade --install opennebula-csi ./helm/opennebula-csi \
  --namespace kube-system \
  --create-namespace \
  --set credentials.existingSecret.name=opennebula-csi-auth \
  --values examples/omni-values.yaml
```

## Related Examples

- `examples/helm-values-existing-secret.yaml`
- `examples/helm-values-single-datastore.yaml`
- `examples/helm-values-multi-datastore.yaml`
- `examples/helm-values-cephfs-dynamic.yaml`
- `examples/helm-values-feature-gates-alpha.yaml`
