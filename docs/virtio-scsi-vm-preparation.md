# Virtio-SCSI (`sd`) VM Preparation and Migration Guide

Block volumes provisioned by `opennebula-csi` default to `devPrefix: "sd"` (`virtio-scsi`) starting in `v0.6.0-rc.3.one.7.4.2`. This guide covers how to configure new and existing OpenNebula `q35` VMs for `virtio-scsi` and lists the migration caveats for existing clusters.

## Why `virtio-scsi` on `q35` VMs

On QEMU/KVM `q35` VMs in OpenNebula 7.4.2, each `virtio-blk` (`vd*`) disk occupies a separate `pcie-root-port` on the root complex. With OpenNebula's default `Q35_ROOT_PORTS = 16`, base guest hardware (boot disk, NIC, video, balloon, USB/serial, bridge) uses ~6 ports, leaving roughly 10 hotplug slots for CSI disks before `one.vm.attach` fails with `ATTACHDISK: virsh attach-device ...`.

Switching CSI block attachments to `virtio-scsi` (`sd*`) consolidates attached CSI disks behind a single shared SCSI controller (up to 256 targets/LUNs per controller) and enables SCSI `UNMAP` (`DISCARD = "unmap"`) for thin-provisioned Ceph RBD reclamation.

## The `q35` 6-Port SATA/AHCI Fallback Hazard

Setting `DEV_PREFIX = "sd"` alone does not give a `q35` VM a `virtio-scsi` bus:

- **Explicit or implicit `q35`**: On `MACHINE = "q35"` VMs — and on `x86_64` VMs with `OS/MACHINE` omitted (which OpenNebula 7.4.2 cold-boots as `q35`, including older templates carrying `CONTEXT/TARGET = "hda"`) — OpenNebula/libvirt attaches `sd*` disks to the onboard 6-port SATA/AHCI controller unless `OS/SD_DISK_BUS = "scsi"` is set.
- **`RAW` XML alone is insufficient**: Injecting `<controller type='scsi' model='virtio-scsi'/>` inside `RAW` does not cause OpenNebula's `vm.diskattach` generator to emit `bus='scsi'`. The CSI guard requires `OS/SD_DISK_BUS = "scsi"`.

## Preparing New OpenNebula VM Templates

Include `SD_DISK_BUS = "scsi"` under `OS` and configure `VIRTIO_SCSI_QUEUES` under `FEATURES` in Omni/OpenNebula worker templates:

```ini
OS = [ ARCH = "x86_64", MACHINE = "q35", SD_DISK_BUS = "scsi" ]
FEATURES = [ GUEST_AGENT = "YES", VIRTIO_SCSI_QUEUES = "auto" ]
```

Notes:
- `FEATURES/VIRTIO_SCSI_QUEUES` accepts `"auto"` or a positive integer. `"0"`, negative numbers, and `"yes"` fail validation.
- Set `virtioBLKQueues` only on `vd` StorageClasses; SCSI multi-queue is configured at the VM controller level via `FEATURES/VIRTIO_SCSI_QUEUES`.

## Preparing Existing OpenNebula VMs (Rolling Maintenance)

A guest OS reboot does not regenerate libvirt domain XML with a `virtio-scsi` controller. Each existing VM must be powered off, updated with `onevm updateconf`, and resumed. Roll one worker node at a time:

### 1. Inspect Current VM Attributes

Record the current `CPU_MODEL`, `GRAPHICS` (especially VNC `PORT`), `OS` (`UUID`, `BOOT`, `ARCH`), `FEATURES`, and `CONTEXT/TARGET`:

```bash
onevm show <VM_ID>
onevm show --output xml <VM_ID>
```

### 2. Cordon and Drain the Worker Node

```bash
kubectl cordon <node>
kubectl drain <node> --ignore-daemonsets --delete-emptydir-data
```

In `q35SCSIGuardMode: "strict"`, preflight (`vm_virtio_scsi_readiness`) excludes cordoned nodes and nodes carrying `node-role.kubernetes.io/control-plane` or `node-role.kubernetes.io/master` `NoSchedule`/`NoExecute` taints from failing Helm upgrades, reporting them as `[WARN]` instead.

### 3. Power Off the VM

```bash
onevm poweroff <VM_ID>
onevm show <VM_ID>   # wait until STATE = POWEROFF (LCM_STATE = LCM_INIT)
```

### 4. Update the VM Configuration via `onevm updateconf`

Because `one.vm.updateconf` **replaces** the entire updatable template subset rather than merging individual keys, preserve `CPU_MODEL`, `GRAPHICS`, `OS` (including `UUID` and any `BOOT`), and `FEATURES` together in a conf file (e.g. `vm-<VM_ID>.conf`):

```ini
CPU_MODEL = [ MODEL = "host-passthrough" ]
GRAPHICS = [ LISTEN = "0.0.0.0", PORT = "<existing-vnc-port>", TYPE = "VNC" ]
OS = [ ARCH = "x86_64", MACHINE = "q35", SD_DISK_BUS = "scsi", UUID = "<existing-vm-uuid>" ]
FEATURES = [ GUEST_AGENT = "YES", VIRTIO_SCSI_QUEUES = "auto" ]
```

Apply and verify the template change before booting:

```bash
onevm updateconf <VM_ID> vm-<VM_ID>.conf
onevm show <VM_ID>
```

### 5. Resume and Verify Readiness

```bash
onevm resume <VM_ID>
kubectl wait --for=condition=Ready node/<node> --timeout=300s
kubectl get opennebulanodes -o wide
```

Confirm:
- `onevm show <VM_ID>` shows `OS/SD_DISK_BUS = "scsi"` and `FEATURES/VIRTIO_SCSI_QUEUES = "auto"`.
- `kubectl get opennebulanodes -o wide` reports `SCSIREADY = true` (`.status.opennebula.virtioSCSIReady: true`, condition `VirtioSCSIReady=True`, reason `VirtioSCSIConfigured`).

### 6. Uncordon and Continue

```bash
kubectl uncordon <node>
```

## Important Migration Notes

### CRD Schema Update Required Before or With Upgrade

`OpenNebulaNode` adds `status.opennebula.{machine,sdDiskBus,virtioSCSIQueues,virtioSCSIReady}`, the `VirtioSCSIReady` condition, and the `SCSIREADY` printer column. Helm does not upgrade CRDs automatically; apply [opennebulaNodes CRD](../helm/opennebula-csi/crds/opennebulaNodes.storageprovider.opennebula.sparkaiur.io.yaml) (or enable Flux `crds: CreateReplace`) when upgrading:

```bash
kubectl apply --server-side -f helm/opennebula-csi/crds/opennebulaNodes.storageprovider.opennebula.sparkaiur.io.yaml
```

### Guard Rollout Progression (`warn` -> `strict`)

- Keep `driver.diskBus.q35SCSIGuardMode: "warn"` during the initial rollout while existing VMs still lack `OS/SD_DISK_BUS = "scsi"`.
- After all schedulable worker nodes show `SCSIREADY = true`, set `driver.diskBus.q35SCSIGuardMode: "strict"`. Both preflight (`vm_virtio_scsi_readiness`) and controller `ControllerPublishVolume` attach checks will then reject non-compliant `q35` / implicit-`q35` worker VMs with `FailedPrecondition`.
- Controller env vars `ONE_CSI_DEFAULT_DEV_PREFIX`, `ONE_CSI_Q35_SCSI_GUARD_MODE`, and `ONE_CSI_VIRTIO_SCSI_MIGRATION_OVERRIDE` are injected only into the controller StatefulSet, not node DaemonSet pods.

### StorageClass Immutability and Hook Ordering

- `StorageClass.parameters` are immutable in Kubernetes. Updating `devPrefix` or `discard` on an existing chart-managed StorageClass requires `storageClassReconcile.enabled: true` (which deletes and recreates the StorageClass) or creating a new StorageClass name (e.g. `ceph-scsi`).
- Mandatory preflight now executes before StorageClass reconciliation (hook weights `-30/-25/-20` for preflight vs. `-15/-12/-10` for `storageclass-reconcile`) and shadows same-named live StorageClasses with pending chart definitions, so invalid parameters fail before any StorageClass is recreated.

### Coexistence and Opt-In `vd` -> `sd` Migration Override

- New `CreateVolume` requests default `devPrefix` to `"sd"` when `parameters.devPrefix` and `driver.diskBus.defaultDevPrefix` are unset.
- Existing `vd` PVs remain immutable in `PV.spec.csi.volumeAttributes` and coexist safely alongside `sd` PVs on the same VM (`virtio-blk` resolves `<sysfs>/serial`; `virtio-scsi` resolves `<sysfs>/device/vpd_pg80`).
- **Per-volume opt-in (`storage-provider.opennebula.sparkaiur.io/migrate-dev-prefix: "sd"`)**: Set on either the `PersistentVolume` or its verified bound `PersistentVolumeClaim` to migrate an individual `vd`/empty volume on its next attach without enabling the cluster-wide override. Removal of the annotation stops future attach migrations, but does not automatically revert an image's already-updated `DEV_PREFIX`.
- **Cluster-wide override (`driver.diskBus.virtioSCSIMigrationOverride: true`)**: Once every schedulable worker has `OS/SD_DISK_BUS = "scsi"`, enabling this flag overrides `vd` / empty PV attachments to `sd` at attach time, reconciles the OpenNebula image's `DEV_PREFIX` to `"sd"` (re-checking live image `DEV_PREFIX`, VM `q35` readiness, and authorization across retries), and lets the node plugin recover `virtio-onecsi-<id>` -> `scsi-0QEMU_QEMU_HARDDISK_onecsi-<id>` transitions when the `onecsi-<id>` serial and filesystem UUID match. Pods must be restarted (detached and re-attached) for an existing PV to move to `sd*`.

### Guest TRIM / UNMAP (`discard`)

`StorageClass.parameters.discard: "unmap"` sets OpenNebula `DISCARD="unmap"` pass-through on `vm.diskattach`. To release freed filesystem blocks back to Ceph RBD, also configure `mountOptions: ["discard"]` on the `StorageClass` or schedule periodic guest `fstrim`.

### Context CDROM Collision Avoidance and Guest Device Names

`nextAvailableDiskTarget` reserves `CONTEXT/TARGET` case-insensitively (`sdb` is skipped when occupied by OpenNebula contextualization, allocating `sdc`, `sdd`, ...). Because Linux binds the OpenNebula context ISO to `/dev/sr0` rather than `/dev/sdb`, the first attached SCSI data disk (`TARGET="sdc"` in OpenNebula) typically appears as `/dev/sdb` inside the guest. The node plugin resolves volumes by `/dev/disk/by-id` serial (`onecsi-<id>`), so guest device letter offsets do not affect mounts or expansion.

### Online `virtio-scsi` Volume Expansion

When guest block capacity lags behind `one.vm.diskresize` in `NodeExpandVolume`, the node plugin writes `"1\n"` to `/sys/dev/block/<major>:<minor>/device/rescan` on retry so the guest kernel refreshes the SCSI disk size without manual intervention.
