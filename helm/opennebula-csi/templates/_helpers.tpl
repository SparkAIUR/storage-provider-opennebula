{{/*
Expand the name of the chart.
*/}}
{{- define "opennebula-csi.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "opennebula-csi.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "opennebula-csi.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "opennebula-csi.namespace" -}}
{{- default .Release.Namespace .Values.namespaceOverride -}}
{{- end }}

{{- define "opennebula-csi.controllerServiceAccountName" -}}
{{- printf "%s-controller-sa" (include "opennebula-csi.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "opennebula-csi.nodeServiceAccountName" -}}
{{- printf "%s-node-sa" (include "opennebula-csi.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "opennebula-csi.inventoryServiceAccountName" -}}
{{- printf "%s-inventory-sa" (include "opennebula-csi.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "opennebula-csi.lastNodeWebhookServiceName" -}}
{{- printf "%s-last-node-webhook" (include "opennebula-csi.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "opennebula-csi.lastNodeWebhookSecretName" -}}
{{- $webhook := (get .Values.driver.lastNodePreference "webhook") | default dict -}}
{{- $existing := (get $webhook "existingSecret") | default dict -}}
{{- if (get $existing "name") -}}
{{- get $existing "name" -}}
{{- else -}}
{{- printf "%s-last-node-webhook-tls" (include "opennebula-csi.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end }}

{{- define "opennebula-csi.lastNodeWebhookFailurePolicy" -}}
{{- $webhook := (get .Values.driver.lastNodePreference "webhook") | default dict -}}
{{- $explicit := trim (printf "%v" ((get $webhook "failurePolicy") | default "")) -}}
{{- if $explicit -}}
{{- $explicit -}}
{{- else if le (int .Values.controller.replicaCount) 1 -}}
{{- "Ignore" -}}
{{- else -}}
{{- "Fail" -}}
{{- end -}}
{{- end }}

{{- define "opennebula-csi.restrictedPodSecurityContext" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
fsGroup: 65532
seccompProfile:
  type: RuntimeDefault
{{- end }}

{{- define "opennebula-csi.restrictedContainerSecurityContext" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
readOnlyRootFilesystem: true
allowPrivilegeEscalation: false
capabilities:
  drop:
    - ALL
seccompProfile:
  type: RuntimeDefault
{{- end }}

{{- define "opennebula-csi.authSecretName" -}}
{{- if .Values.credentials.existingSecret.name -}}
{{- .Values.credentials.existingSecret.name -}}
{{- else -}}
{{- $_ := required "Set credentials.existingSecret.name or credentials.inlineAuth" .Values.credentials.inlineAuth -}}
{{- printf "%s-auth" (include "opennebula-csi.fullname" .) -}}
{{- end -}}
{{- end }}

{{- define "opennebula-csi.authSecretKey" -}}
{{- default "credentials" .Values.credentials.existingSecret.key -}}
{{- end }}

{{- define "opennebula-csi.preflightImageRepository" -}}
{{- default .Values.image.repository .Values.preflight.image.repository -}}
{{- end }}

{{- define "opennebula-csi.preflightImageTag" -}}
{{- default .Values.image.tag .Values.preflight.image.tag -}}
{{- end }}

{{- define "opennebula-csi.storageClassReconcileImageRepository" -}}
{{- default .Values.image.repository .Values.storageClassReconcile.image.repository -}}
{{- end }}

{{- define "opennebula-csi.storageClassReconcileImageTag" -}}
{{- default .Values.image.tag .Values.storageClassReconcile.image.tag -}}
{{- end }}

{{- define "opennebula-csi.storageClassSpecHash" -}}
{{- $params := dict -}}
{{- range $key, $value := (default dict .parameters) -}}
{{- $_ := set $params $key (printf "%v" $value) -}}
{{- end -}}
{{- $spec := dict "allowVolumeExpansion" (default false .allowVolumeExpansion) "allowedTopologies" (default (list) .allowedTopologies) "mountOptions" (default (list) .mountOptions) "parameters" $params "provisioner" "csi.opennebula.io" "reclaimPolicy" (default "Delete" .reclaimPolicy) "volumeBindingMode" (default "Immediate" .volumeBindingMode) -}}
{{- toJson $spec | sha256sum -}}
{{- end }}

{{- define "opennebula-csi.driverCommonEnv" -}}
{{- $root := . -}}
{{- $componentKey := "driver" -}}
{{- $inventoryEnabledOverrideSet := false -}}
{{- $inventoryEnabledOverride := false -}}
{{- if kindIs "map" . -}}
  {{- if hasKey . "context" -}}
    {{- $root = get . "context" -}}
  {{- end -}}
  {{- if hasKey . "component" -}}
    {{- $componentKey = get . "component" -}}
  {{- end -}}
  {{- if hasKey . "inventoryEnabledOverride" -}}
    {{- $inventoryEnabledOverrideSet = true -}}
    {{- $inventoryEnabledOverride = (get . "inventoryEnabledOverride") -}}
  {{- end -}}
{{- end -}}
{{- $inventory := (get $root.Values "inventoryController") | default dict -}}
{{- $componentValues := (get $root.Values $componentKey) | default dict -}}
{{- $driverKubeAPI := (get $root.Values.driver "kubeAPI") | default dict -}}
{{- $componentKubeAPI := (get $componentValues "kubeAPI") | default dict -}}
{{- $kubeAPIQPS := (get $componentKubeAPI "qps") | default ((get $driverKubeAPI "qps") | default 20) -}}
{{- $kubeAPIBurst := (get $componentKubeAPI "burst") | default ((get $driverKubeAPI "burst") | default 40) -}}
{{- $inventoryResync := (get $inventory "resyncSeconds") | default dict -}}
{{- $inventoryValidation := (get $inventory "validation") | default dict -}}
{{- $nodeExpand := (get $root.Values.driver "nodeExpand") | default dict -}}
{{- $nodeDeviceCache := (get $root.Values.driver "nodeDeviceCache") | default dict -}}
{{- $hotplugQueue := (get $root.Values.driver "hotplugQueue") | default dict -}}
{{- $diskBus := (get $root.Values.driver "diskBus") | default dict -}}
{{- $diskBusDefaultDevPrefix := (get $diskBus "defaultDevPrefix") | default "" -}}
{{- $diskBusQ35GuardMode := (get $diskBus "q35SCSIGuardMode") | default "warn" -}}
{{- $diskBusVirtioSCSIMigrationOverride := dig "virtioSCSIMigrationOverride" false $diskBus -}}
{{- $hotplugDiagnostics := (get $root.Values.driver "hotplugDiagnostics") | default dict -}}
{{- $nodeHotplugGuard := (get $root.Values.driver "nodeHotplugGuard") | default dict -}}
{{- $localRestart := (get $root.Values.driver "localRestartOptimization") | default dict -}}
{{- $maintenanceMode := (get $root.Values.driver "maintenanceMode") | default dict -}}
{{- $metadataDriftQuarantine := (get $root.Values.driver "metadataDriftQuarantine") | default dict -}}
{{- $hostArtifactQuarantine := (get $root.Values.driver "hostArtifactQuarantine") | default dict -}}
{{- $localDeviceRecovery := (get $root.Values.driver "localDeviceRecovery") | default dict -}}
{{- $localRWORecovery := (get $root.Values.driver "localRWOStaleMountRecovery") | default dict -}}
{{- $lastNodePreference := (get $root.Values.driver "lastNodePreference") | default dict -}}
{{- $lastNodePreferenceWebhook := (get $lastNodePreference "webhook") | default dict -}}
{{- $stuckAttachmentReconciler := (get $root.Values.driver "stuckAttachmentReconciler") | default dict -}}
{{- $adaptiveTimeout := (get $root.Values.driver "adaptiveTimeout") | default dict -}}
{{- $nodeDeviceCacheEnabled := dig "enabled" true $nodeDeviceCache -}}
{{- $nodeDeviceCacheTTLSeconds := (get $nodeDeviceCache "ttlSeconds") | default 600 -}}
{{- $nodeDeviceUdevSettleTimeoutSeconds := index $nodeDeviceCache "udevSettleTimeoutSeconds" -}}
{{- if kindIs "invalid" $nodeDeviceUdevSettleTimeoutSeconds -}}
  {{- $nodeDeviceUdevSettleTimeoutSeconds = 10 -}}
{{- end -}}
{{- $nodeDeviceRescanOnMissEnabled := dig "rescanOnMissEnabled" true $nodeDeviceCache -}}
{{- $nodeExpandVerifyTimeoutSeconds := (get $nodeExpand "verifyTimeoutSeconds") | default 120 -}}
{{- $nodeExpandRetryIntervalSeconds := (get $nodeExpand "retryIntervalSeconds") | default 2 -}}
{{- $nodeExpandSizeToleranceBytes := (get $nodeExpand "sizeToleranceBytes") | default 134217728 -}}
{{- $hotplugQueueEnabled := dig "enabled" true $hotplugQueue -}}
{{- $hotplugQueueMaxWaitSeconds := (get $hotplugQueue "maxWaitSeconds") | default 180 -}}
{{- $hotplugQueueAgeBoostSeconds := (get $hotplugQueue "ageBoostSeconds") | default 30 -}}
{{- $hotplugQueueDedupeEnabled := dig "dedupeEnabled" true $hotplugQueue -}}
{{- $hotplugQueuePerItemWaitSeconds := (get $hotplugQueue "perItemWaitSeconds") | default 60 -}}
{{- $hotplugQueueMaxWaitCapSeconds := (get $hotplugQueue "maxWaitCapSeconds") | default 900 -}}
{{- $hotplugQueueMaxActiveSeconds := (get $hotplugQueue "maxActiveSeconds") | default 900 -}}
{{- $hotplugQueueSnapshotDebounceSeconds := (get $hotplugQueue "snapshotDebounceSeconds") | default 2 -}}
{{- $hotplugDiagnosticsEnabled := dig "enabled" true $hotplugDiagnostics -}}
{{- $hotplugDiagnosticsStuckAfterSeconds := (get $hotplugDiagnostics "stuckAfterSeconds") | default 300 -}}
{{- $hotplugDiagnosticsProgressWindowSeconds := (get $hotplugDiagnostics "progressWindowSeconds") | default 60 -}}
{{- $hotplugDiagnosticsRecoveryMode := (get $hotplugDiagnostics "recoveryMode") | default "readOnly" -}}
{{- $nodeHotplugGuardEnabled := dig "enabled" true $nodeHotplugGuard -}}
{{- $nodeHotplugGuardFailureThreshold := (get $nodeHotplugGuard "failureThreshold") | default 2 -}}
{{- $nodeHotplugGuardRequireKubernetesReady := dig "requireKubernetesReady" true $nodeHotplugGuard -}}
{{- $nodeHotplugGuardRequireOpenNebulaReady := dig "requireOpenNebulaReady" true $nodeHotplugGuard -}}
{{- $localRestartEnabled := dig "enabled" true $localRestart -}}
{{- $localRestartDetachGrace := (get $localRestart "detachGraceSeconds") | default 90 -}}
{{- $localRestartDetachGraceMax := (get $localRestart "maxDetachGraceSeconds") | default 300 -}}
{{- $localRestartRequireNodeReady := dig "requireNodeReady" true $localRestart -}}
{{- $maintenanceReleaseMinSeconds := (get $maintenanceMode "releaseMinSeconds") | default 300 -}}
{{- $maintenanceReleaseMaxSeconds := (get $maintenanceMode "releaseMaxSeconds") | default 1800 -}}
{{- $metadataDriftQuarantineEnabled := dig "enabled" true $metadataDriftQuarantine -}}
{{- $metadataDriftQuarantineFailureThreshold := (get $metadataDriftQuarantine "failureThreshold") | default 2 -}}
{{- $metadataDriftQuarantineTTLSeconds := (get $metadataDriftQuarantine "ttlSeconds") | default 1800 -}}
{{- $hostArtifactQuarantineEnabled := dig "enabled" true $hostArtifactQuarantine -}}
{{- $hostArtifactQuarantineFailureThreshold := (get $hostArtifactQuarantine "failureThreshold") | default 1 -}}
{{- $hostArtifactQuarantineTTLSeconds := (get $hostArtifactQuarantine "ttlSeconds") | default 3600 -}}
{{- $localDeviceRecoveryEnabled := dig "enabled" true $localDeviceRecovery -}}
{{- $localDeviceRecoveryMinAttempts := (get $localDeviceRecovery "minAttempts") | default 3 -}}
{{- $localDeviceRecoveryMinAgeSeconds := (get $localDeviceRecovery "minAgeSeconds") | default 60 -}}
{{- $localDeviceRecoveryIntervalSeconds := (get $localDeviceRecovery "intervalSeconds") | default 15 -}}
{{- $localDeviceRecoveryCooldownSeconds := (get $localDeviceRecovery "cooldownSeconds") | default 300 -}}
{{- $localDeviceRecoveryMaxAttempts := (get $localDeviceRecovery "maxAttemptsPerVolume") | default 2 -}}
{{- $localRWORecoveryActivePod := (get $localRWORecovery "activePodRecovery") | default false -}}
{{- $localRWORecoveryMaxAttempts := (get $localRWORecovery "maxAttempts") | default 3 -}}
{{- $localRWORecoveryBackoffSeconds := (get $localRWORecovery "backoffSeconds") | default 10 -}}
{{- $lastNodePreferenceEnabled := dig "enabled" true $lastNodePreference -}}
{{- $lastNodePreferencePolicy := (get $lastNodePreference "policy") | default "local-single-writer" -}}
{{- $lastNodePreferenceWebhookEnabled := dig "enabled" true $lastNodePreferenceWebhook -}}
{{- $lastNodePreferenceWebhookPort := (get $lastNodePreferenceWebhook "port") | default 9443 -}}
{{- $lastNodePreferenceWebhookFailurePolicy := include "opennebula-csi.lastNodeWebhookFailurePolicy" $root -}}
{{- $stuckAttachmentReconcilerEnabled := dig "enabled" true $stuckAttachmentReconciler -}}
{{- $stuckAttachmentReconcilerIntervalSeconds := (get $stuckAttachmentReconciler "intervalSeconds") | default 60 -}}
{{- $stuckAttachmentOrphanGraceSeconds := (get $stuckAttachmentReconciler "orphanGraceSeconds") | default 120 -}}
{{- $stuckAttachmentStaleVAGraceSeconds := (get $stuckAttachmentReconciler "staleVolumeAttachmentGraceSeconds") | default 90 -}}
{{- $adaptiveTimeoutEnabled := dig "enabled" true $adaptiveTimeout -}}
{{- $adaptiveTimeoutMinSamples := (get $adaptiveTimeout "minSamples") | default 8 -}}
{{- $adaptiveTimeoutSampleWindow := (get $adaptiveTimeout "sampleWindow") | default 20 -}}
{{- $adaptiveTimeoutP95MultiplierPercent := (get $adaptiveTimeout "p95MultiplierPercent") | default 400 -}}
{{- $adaptiveTimeoutMaxSeconds := (get $adaptiveTimeout "maxSeconds") | default 1800 -}}
{{- if ne $componentKey "node" }}
- name: ONE_XMLRPC
  value: {{ $root.Values.oneApiEndpoint | quote }}
- name: ONE_AUTH
  valueFrom:
    secretKeyRef:
      name: {{ include "opennebula-csi.authSecretName" $root }}
      key: {{ include "opennebula-csi.authSecretKey" $root }}
{{- end }}
{{- $inventoryEnabled := (get $inventory "enabled") | default false -}}
{{- if $inventoryEnabledOverrideSet -}}
{{- $inventoryEnabled = $inventoryEnabledOverride -}}
{{- end -}}
{{- $inventoryAuthorityMode := (get $inventory "authorityMode") | default "strict" -}}
{{- $inventoryResyncDatastores := (get $inventoryResync "datastores") | default 60 -}}
{{- $inventoryResyncNodes := (get $inventoryResync "nodes") | default 30 -}}
{{- $inventoryLeaderElectionID := (get $inventory "leaderElectionID") | default "opennebula-csi-inventory-controller" -}}
{{- $inventoryNamespace := (get $inventory "namespace") | default "" -}}
{{- if eq (trim (printf "%v" $inventoryNamespace)) "" -}}
{{- $inventoryNamespace = include "opennebula-csi.namespace" $root -}}
{{- end }}
{{- $inventoryValidationEnabled := dig "enabled" true $inventoryValidation -}}
{{- $inventoryValidationDefaultImage := (get $inventoryValidation "defaultImage") | default "alpine:3.22" }}
- name: ONE_CSI_CEPH_BRIDGE_IDENTITIES
  value: {{ if $root.Values.driver.cephBridgeIdentities }}{{ toJson $root.Values.driver.cephBridgeIdentities | quote }}{{ else }}""{{ end }}
{{- if $root.Values.driver.defaultDatastores }}
- name: ONE_CSI_DEFAULT_DATASTORES
  value: {{ join "," $root.Values.driver.defaultDatastores | quote }}
{{- end }}
{{- if $root.Values.driver.datastoreSelectionPolicy }}
- name: ONE_CSI_DATASTORE_SELECTION_POLICY
  value: {{ $root.Values.driver.datastoreSelectionPolicy | quote }}
{{- end }}
{{- if $root.Values.driver.allowedDatastoreTypes }}
- name: ONE_CSI_ALLOWED_DATASTORE_TYPES
  value: {{ join "," $root.Values.driver.allowedDatastoreTypes | quote }}
{{- end }}
{{- if $root.Values.metrics.driver.enabled }}
- name: ONE_CSI_METRICS_ENDPOINT
  value: {{ printf ":%v" $root.Values.metrics.driver.port | quote }}
{{- if $root.Values.metrics.path }}
- name: ONE_CSI_METRICS_PATH
  value: {{ $root.Values.metrics.path | quote }}
{{- end }}
{{- else }}
- name: ONE_CSI_METRICS_ENDPOINT
  value: ""
{{- end }}
- name: ONE_CSI_VM_HOTPLUG_TIMEOUT_SECONDS
  value: {{ $root.Values.driver.vmHotplugTimeoutSeconds | quote }}
- name: ONE_CSI_VM_HOTPLUG_TIMEOUT_BASE_SECONDS
  value: {{ $root.Values.driver.vmHotplugTimeoutBaseSeconds | quote }}
- name: ONE_CSI_VM_HOTPLUG_TIMEOUT_PER_100GI_SECONDS
  value: {{ $root.Values.driver.vmHotplugTimeoutPer100GiSeconds | quote }}
- name: ONE_CSI_VM_HOTPLUG_TIMEOUT_MAX_SECONDS
  value: {{ $root.Values.driver.vmHotplugTimeoutMaxSeconds | quote }}
- name: ONE_CSI_VM_HOTPLUG_STUCK_VM_COOLDOWN_SECONDS
  value: {{ $root.Values.driver.vmHotplugStuckVmCooldownSeconds | quote }}
- name: ONE_CSI_NODE_DEVICE_DISCOVERY_TIMEOUT_SECONDS
  value: {{ $root.Values.driver.nodeDeviceDiscoveryTimeoutSeconds | quote }}
- name: ONE_CSI_NODE_EXPAND_VERIFY_TIMEOUT_SECONDS
  value: {{ $nodeExpandVerifyTimeoutSeconds | quote }}
- name: ONE_CSI_NODE_EXPAND_RETRY_INTERVAL_SECONDS
  value: {{ $nodeExpandRetryIntervalSeconds | quote }}
- name: ONE_CSI_NODE_EXPAND_SIZE_TOLERANCE_BYTES
  value: {{ $nodeExpandSizeToleranceBytes | int | quote }}
- name: ONE_CSI_NODE_DEVICE_CACHE_ENABLED
  value: {{ $nodeDeviceCacheEnabled | quote }}
- name: ONE_CSI_NODE_DEVICE_CACHE_TTL_SECONDS
  value: {{ $nodeDeviceCacheTTLSeconds | quote }}
- name: ONE_CSI_NODE_DEVICE_UDEV_SETTLE_TIMEOUT_SECONDS
  value: {{ $nodeDeviceUdevSettleTimeoutSeconds | quote }}
- name: ONE_CSI_NODE_DEVICE_RESCAN_ON_MISS_ENABLED
  value: {{ $nodeDeviceRescanOnMissEnabled | quote }}
- name: ONE_CSI_HOTPLUG_QUEUE_ENABLED
  value: {{ $hotplugQueueEnabled | quote }}
- name: ONE_CSI_HOTPLUG_QUEUE_MAX_WAIT_SECONDS
  value: {{ $hotplugQueueMaxWaitSeconds | quote }}
- name: ONE_CSI_HOTPLUG_QUEUE_AGE_BOOST_SECONDS
  value: {{ $hotplugQueueAgeBoostSeconds | quote }}
- name: ONE_CSI_HOTPLUG_QUEUE_DEDUPE_ENABLED
  value: {{ $hotplugQueueDedupeEnabled | quote }}
- name: ONE_CSI_HOTPLUG_QUEUE_PER_ITEM_WAIT_SECONDS
  value: {{ $hotplugQueuePerItemWaitSeconds | quote }}
- name: ONE_CSI_HOTPLUG_QUEUE_MAX_WAIT_CAP_SECONDS
  value: {{ $hotplugQueueMaxWaitCapSeconds | quote }}
- name: ONE_CSI_HOTPLUG_QUEUE_MAX_ACTIVE_SECONDS
  value: {{ $hotplugQueueMaxActiveSeconds | quote }}
- name: ONE_CSI_HOTPLUG_QUEUE_SNAPSHOT_DEBOUNCE_SECONDS
  value: {{ $hotplugQueueSnapshotDebounceSeconds | quote }}
- name: ONE_CSI_HOTPLUG_DIAGNOSTICS_ENABLED
  value: {{ $hotplugDiagnosticsEnabled | quote }}
- name: ONE_CSI_HOTPLUG_DIAGNOSTICS_STUCK_AFTER_SECONDS
  value: {{ $hotplugDiagnosticsStuckAfterSeconds | quote }}
- name: ONE_CSI_HOTPLUG_DIAGNOSTICS_PROGRESS_WINDOW_SECONDS
  value: {{ $hotplugDiagnosticsProgressWindowSeconds | quote }}
- name: ONE_CSI_HOTPLUG_DIAGNOSTICS_RECOVERY_MODE
  value: {{ $hotplugDiagnosticsRecoveryMode | quote }}
- name: ONE_CSI_NODE_HOTPLUG_GUARD_ENABLED
  value: {{ $nodeHotplugGuardEnabled | quote }}
- name: ONE_CSI_NODE_HOTPLUG_GUARD_FAILURE_THRESHOLD
  value: {{ $nodeHotplugGuardFailureThreshold | quote }}
- name: ONE_CSI_NODE_HOTPLUG_GUARD_REQUIRE_KUBERNETES_READY
  value: {{ $nodeHotplugGuardRequireKubernetesReady | quote }}
- name: ONE_CSI_NODE_HOTPLUG_GUARD_REQUIRE_OPENNEBULA_READY
  value: {{ $nodeHotplugGuardRequireOpenNebulaReady | quote }}
- name: ONE_CSI_LOCAL_RESTART_OPTIMIZATION_ENABLED
  value: {{ $localRestartEnabled | quote }}
- name: ONE_CSI_LOCAL_RESTART_DETACH_GRACE_SECONDS
  value: {{ $localRestartDetachGrace | quote }}
- name: ONE_CSI_LOCAL_RESTART_DETACH_GRACE_MAX_SECONDS
  value: {{ $localRestartDetachGraceMax | quote }}
- name: ONE_CSI_LOCAL_RESTART_REQUIRE_NODE_READY
  value: {{ $localRestartRequireNodeReady | quote }}
- name: ONE_CSI_MAINTENANCE_RELEASE_MIN_SECONDS
  value: {{ $maintenanceReleaseMinSeconds | quote }}
- name: ONE_CSI_MAINTENANCE_RELEASE_MAX_SECONDS
  value: {{ $maintenanceReleaseMaxSeconds | quote }}
- name: ONE_CSI_METADATA_DRIFT_QUARANTINE_ENABLED
  value: {{ $metadataDriftQuarantineEnabled | quote }}
- name: ONE_CSI_METADATA_DRIFT_QUARANTINE_FAILURE_THRESHOLD
  value: {{ $metadataDriftQuarantineFailureThreshold | quote }}
- name: ONE_CSI_METADATA_DRIFT_QUARANTINE_TTL_SECONDS
  value: {{ $metadataDriftQuarantineTTLSeconds | quote }}
- name: ONE_CSI_HOST_ARTIFACT_QUARANTINE_ENABLED
  value: {{ $hostArtifactQuarantineEnabled | quote }}
- name: ONE_CSI_HOST_ARTIFACT_QUARANTINE_FAILURE_THRESHOLD
  value: {{ $hostArtifactQuarantineFailureThreshold | quote }}
- name: ONE_CSI_HOST_ARTIFACT_QUARANTINE_TTL_SECONDS
  value: {{ $hostArtifactQuarantineTTLSeconds | quote }}
- name: ONE_CSI_LOCAL_DEVICE_RECOVERY_ENABLED
  value: {{ $localDeviceRecoveryEnabled | quote }}
- name: ONE_CSI_LOCAL_DEVICE_RECOVERY_MIN_ATTEMPTS
  value: {{ $localDeviceRecoveryMinAttempts | quote }}
- name: ONE_CSI_LOCAL_DEVICE_RECOVERY_MIN_AGE_SECONDS
  value: {{ $localDeviceRecoveryMinAgeSeconds | quote }}
- name: ONE_CSI_LOCAL_DEVICE_RECOVERY_INTERVAL_SECONDS
  value: {{ $localDeviceRecoveryIntervalSeconds | quote }}
- name: ONE_CSI_LOCAL_DEVICE_RECOVERY_COOLDOWN_SECONDS
  value: {{ $localDeviceRecoveryCooldownSeconds | quote }}
- name: ONE_CSI_LOCAL_DEVICE_RECOVERY_MAX_ATTEMPTS_PER_VOLUME
  value: {{ $localDeviceRecoveryMaxAttempts | quote }}
- name: ONE_CSI_LOCAL_RWO_STALE_MOUNT_ACTIVE_POD_RECOVERY
  value: {{ $localRWORecoveryActivePod | quote }}
- name: ONE_CSI_LOCAL_RWO_STALE_MOUNT_MAX_ATTEMPTS
  value: {{ $localRWORecoveryMaxAttempts | quote }}
- name: ONE_CSI_LOCAL_RWO_STALE_MOUNT_BACKOFF_SECONDS
  value: {{ $localRWORecoveryBackoffSeconds | quote }}
- name: ONE_CSI_LAST_NODE_PREFERENCE_ENABLED
  value: {{ $lastNodePreferenceEnabled | quote }}
- name: ONE_CSI_LAST_NODE_PREFERENCE_POLICY
  value: {{ $lastNodePreferencePolicy | quote }}
- name: ONE_CSI_LAST_NODE_PREFERENCE_WEBHOOK_ENABLED
  value: {{ $lastNodePreferenceWebhookEnabled | quote }}
- name: ONE_CSI_LAST_NODE_PREFERENCE_WEBHOOK_PORT
  value: {{ $lastNodePreferenceWebhookPort | quote }}
- name: ONE_CSI_LAST_NODE_PREFERENCE_FAILURE_POLICY
  value: {{ $lastNodePreferenceWebhookFailurePolicy | quote }}
- name: ONE_CSI_STUCK_ATTACHMENT_RECONCILER_ENABLED
  value: {{ $stuckAttachmentReconcilerEnabled | quote }}
- name: ONE_CSI_STUCK_ATTACHMENT_RECONCILER_INTERVAL_SECONDS
  value: {{ $stuckAttachmentReconcilerIntervalSeconds | quote }}
- name: ONE_CSI_STUCK_ATTACHMENT_ORPHAN_GRACE_SECONDS
  value: {{ $stuckAttachmentOrphanGraceSeconds | quote }}
- name: ONE_CSI_STUCK_ATTACHMENT_STALE_VA_GRACE_SECONDS
  value: {{ $stuckAttachmentStaleVAGraceSeconds | quote }}
- name: ONE_CSI_HOTPLUG_ADAPTIVE_TIMEOUT_ENABLED
  value: {{ $adaptiveTimeoutEnabled | quote }}
- name: ONE_CSI_HOTPLUG_ADAPTIVE_MIN_SAMPLES
  value: {{ $adaptiveTimeoutMinSamples | quote }}
- name: ONE_CSI_HOTPLUG_ADAPTIVE_SAMPLE_WINDOW
  value: {{ $adaptiveTimeoutSampleWindow | quote }}
- name: ONE_CSI_HOTPLUG_ADAPTIVE_P95_MULTIPLIER_PERCENT
  value: {{ $adaptiveTimeoutP95MultiplierPercent | quote }}
- name: ONE_CSI_HOTPLUG_ADAPTIVE_MAX_SECONDS
  value: {{ $adaptiveTimeoutMaxSeconds | quote }}
- name: ONE_CSI_PREFLIGHT_LOCAL_IMMEDIATE_BINDING_POLICY
  value: {{ $root.Values.preflight.localImmediateBindingPolicy | quote }}
- name: ONE_CSI_KUBE_API_QPS
  value: {{ $kubeAPIQPS | quote }}
- name: ONE_CSI_KUBE_API_BURST
  value: {{ $kubeAPIBurst | quote }}
- name: ONE_CSI_INVENTORY_CONTROLLER_ENABLED
  value: {{ $inventoryEnabled | quote }}
- name: ONE_CSI_INVENTORY_DATASTORE_AUTHORITY_MODE
  value: {{ $inventoryAuthorityMode | quote }}
- name: ONE_CSI_INVENTORY_RESYNC_DATASTORES_SECONDS
  value: {{ $inventoryResyncDatastores | quote }}
- name: ONE_CSI_INVENTORY_RESYNC_NODES_SECONDS
  value: {{ $inventoryResyncNodes | quote }}
- name: ONE_CSI_INVENTORY_CONTROLLER_LEADER_ELECTION_ID
  value: {{ $inventoryLeaderElectionID | quote }}
- name: ONE_CSI_INVENTORY_CONTROLLER_NAMESPACE
  value: {{ $inventoryNamespace | quote }}
- name: ONE_CSI_INVENTORY_VALIDATION_ENABLED
  value: {{ $inventoryValidationEnabled | quote }}
- name: ONE_CSI_INVENTORY_VALIDATION_DEFAULT_IMAGE
  value: {{ $inventoryValidationDefaultImage | quote }}
{{- if ne $componentKey "node" }}
- name: ONE_CSI_DEFAULT_DEV_PREFIX
  value: {{ $diskBusDefaultDevPrefix | quote }}
- name: ONE_CSI_Q35_SCSI_GUARD_MODE
  value: {{ $diskBusQ35GuardMode | quote }}
- name: ONE_CSI_VIRTIO_SCSI_MIGRATION_OVERRIDE
  value: {{ $diskBusVirtioSCSIMigrationOverride | quote }}
{{- end }}
- name: ONE_CSI_FEATURE_GATES
  value: "compatibilityAwareSelection={{ $root.Values.featureGates.compatibilityAwareSelection }},detachedDiskExpansion={{ $root.Values.featureGates.detachedDiskExpansion }},cephfsExpansion={{ $root.Values.featureGates.cephfsExpansion }},cephfsSnapshots={{ $root.Values.featureGates.cephfsSnapshots }},cephfsClones={{ $root.Values.featureGates.cephfsClones }},cephfsSelfHealing={{ $root.Values.featureGates.cephfsSelfHealing }},cephfsPersistentRecovery={{ $root.Values.featureGates.cephfsPersistentRecovery }},cephfsKernelMounts={{ $root.Values.featureGates.cephfsKernelMounts }},localRWOStaleMountRecovery={{ $root.Values.featureGates.localRWOStaleMountRecovery }},localRWOAutoProtection={{ $root.Values.featureGates.localRWOAutoProtection }},topologyAccessibility={{ $root.Values.featureGates.topologyAccessibility }}"
{{- with $root.Values.driver.env }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{- define "opennebula-csi.sentryEnv" -}}
{{- $sentry := (get .Values "sentry") | default dict -}}
{{- if (get $sentry "enabled") | default false -}}
  {{- $existingSecret := (get $sentry "existingSecret") | default dict -}}
  {{- $secretName := trim (printf "%v" ((get $existingSecret "name") | default "")) -}}
  {{- $secretKey := trim (printf "%v" ((get $existingSecret "key") | default "SENTRY_DSN")) -}}
  {{- if eq $secretKey "" -}}{{- $secretKey = "SENTRY_DSN" -}}{{- end -}}
  {{- $dsn := trim (printf "%v" ((get $sentry "dsn") | default "")) -}}
  {{- $environment := trim (printf "%v" ((get $sentry "environment") | default "")) -}}
  {{- $cluster := trim (printf "%v" ((get $sentry "cluster") | default "")) -}}
  {{- $release := trim (printf "%v" ((get $sentry "release") | default "")) -}}
  {{- $sampleRate := (get $sentry "sampleRate") | default "1.0" -}}
  {{- $tracesSampleRate := (get $sentry "tracesSampleRate") | default "0.1" -}}
  {{- $logsEnabled := dig "logsEnabled" true $sentry -}}
  {{- $envs := list -}}
  {{- if $secretName -}}
    {{- $envs = append $envs (dict "name" "ONE_CSI_SENTRY_DSN" "valueFrom" (dict "secretKeyRef" (dict "name" $secretName "key" $secretKey))) -}}
  {{- else if $dsn -}}
    {{- $envs = append $envs (dict "name" "ONE_CSI_SENTRY_DSN" "value" $dsn) -}}
  {{- end -}}
  {{- if $environment -}}
    {{- $envs = append $envs (dict "name" "ONE_CSI_SENTRY_ENVIRONMENT" "value" $environment) -}}
  {{- end -}}
  {{- if $cluster -}}
    {{- $envs = append $envs (dict "name" "ONE_CSI_SENTRY_CLUSTER" "value" $cluster) -}}
  {{- end -}}
  {{- if $release -}}
    {{- $envs = append $envs (dict "name" "ONE_CSI_SENTRY_RELEASE" "value" $release) -}}
  {{- end -}}
  {{- $envs = append $envs (dict "name" "ONE_CSI_SENTRY_SAMPLE_RATE" "value" (printf "%v" $sampleRate)) -}}
  {{- $envs = append $envs (dict "name" "ONE_CSI_SENTRY_TRACES_SAMPLE_RATE" "value" (printf "%v" $tracesSampleRate)) -}}
  {{- $envs = append $envs (dict "name" "ONE_CSI_SENTRY_LOGS_ENABLED" "value" (printf "%v" $logsEnabled)) -}}
  {{- toYaml $envs -}}
{{- end -}}
{{- end }}

{{- define "opennebula-csi.normalizedEnv" -}}
{{- $env := deepCopy . -}}
{{- range $field := list "value" "valueFrom" -}}
  {{- if kindIs "invalid" (get $env $field) -}}
    {{- $_ := unset $env $field -}}
  {{- end -}}
{{- end -}}
{{- $ref := get $env "valueFrom" -}}
{{- if kindIs "map" $ref -}}
  {{- range $name, $source := $ref -}}
    {{- if kindIs "invalid" $source -}}
      {{- $_ := unset $ref $name -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- toYaml $env -}}
{{- end -}}

{{- define "opennebula-csi.preflightCensusEnv" -}}
{{- $providerSettings := dict "ONE_XMLRPC" "oneApiEndpoint" "ONE_AUTH" "credentials" "ONE_CSI_CEPH_BRIDGE_IDENTITIES" "driver.cephBridgeIdentities" -}}
{{- $sharedProviderEnv := dict -}}
{{- range $env := include "opennebula-csi.driverCommonEnv" . | fromYamlArray -}}
  {{- with $setting := get $providerSettings $env.name -}}
    {{- $env = include "opennebula-csi.normalizedEnv" $env | fromYaml -}}
    {{- $value := get $env "value" -}}
    {{- if kindIs "invalid" $value -}}{{- $value = "" -}}{{- end -}}
    {{- $ref := get $env "valueFrom" -}}
    {{- $keyRef := and (kindIs "map" $ref) (eq (len $ref) 1) (or (get $ref "secretKeyRef") (get $ref "configMapKeyRef")) -}}
    {{- $invalidSource := and (hasKey $env "valueFrom") (not (kindIs "invalid" $ref)) (or (not $keyRef) $value) -}}
    {{- if or $invalidSource (not (kindIs "string" $value)) (regexMatch "\\$\\([^)]*\\)" (replace "$$" "_" $value)) -}}
      {{- fail (printf "mandatory preflight needs a shared literal or Secret or ConfigMap key reference for %s. Use %s or driver.env" $env.name $setting) -}}
    {{- end -}}
    {{- $_ := set $sharedProviderEnv $env.name $env -}}
  {{- end -}}
{{- end -}}
{{- $settings := dict
  "ONE_CSI_DEFAULT_DATASTORES" "driver.defaultDatastores"
  "ONE_CSI_ALLOWED_DATASTORE_TYPES" "driver.allowedDatastoreTypes"
  "ONE_CSI_DATASTORE_SELECTION_POLICY" "driver.datastoreSelectionPolicy" -}}
{{- $census := list -}}
{{- range $source, $entries := dict "driver.env" .Values.driver.env "controller.extraEnv" .Values.controller.extraEnv -}}
  {{- $seenProviderEnv := dict -}}
  {{- range $env := $entries -}}
    {{- if hasKey $providerSettings $env.name -}}
      {{- if hasKey $seenProviderEnv $env.name -}}
        {{- fail (printf "mandatory preflight rejects duplicate %s in %s" $env.name $source) -}}
      {{- end -}}
      {{- $_ := set $seenProviderEnv $env.name true -}}
      {{- if and (eq $source "controller.extraEnv") (not (deepEqual (include "opennebula-csi.normalizedEnv" $env | fromYaml) (get $sharedProviderEnv $env.name))) -}}
        {{- fail (printf "mandatory preflight requires the same %s in the controller and hook; use %s or driver.env" $env.name (get $providerSettings $env.name)) -}}
      {{- end -}}
    {{- end -}}
    {{- $original := replace "ONE_CSI_PREFLIGHT_CENSUS_" "ONE_CSI_" $env.name -}}
    {{- if and (ne $original $env.name) (hasKey $settings $original) -}}
      {{- fail (printf "mandatory preflight reserves %s in %s" $env.name $source) -}}
    {{- end -}}
    {{- with $setting := get $settings $env.name -}}
      {{- $env = include "opennebula-csi.normalizedEnv" $env | fromYaml -}}
      {{- $value := get $env "value" -}}
      {{- $ref := get $env "valueFrom" -}}
      {{- $sources := $ref | default dict -}}
      {{- $keyRef := and (kindIs "map" $sources) (eq (len $sources) 1) (or (hasKey $sources "configMapKeyRef") (hasKey $sources "secretKeyRef")) -}}
      {{- $invalidSource := and (hasKey $env "valueFrom") (not (kindIs "invalid" $ref)) (or (not $keyRef) $value) -}}
      {{- if or $invalidSource (not (kindIs "string" $value)) (regexMatch "\\$\\([^)]*\\)" (replace "$$" "_" $value)) -}}
        {{- fail (printf "mandatory preflight cannot mirror %s %s: use a literal without variable expansion, a ConfigMap or Secret key reference, or the shared %s setting" $source $env.name $setting) -}}
      {{- end -}}
      {{- if eq $source "controller.extraEnv" -}}
        {{- $name := replace "ONE_CSI_" "ONE_CSI_PREFLIGHT_CENSUS_" $env.name -}}
        {{- $census = append $census (set (deepCopy $env) "name" $name) -}}
      {{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- with $census -}}
  {{- toYaml . -}}
{{- end -}}
{{- end -}}

{{- define "opennebula-csi.image" -}}
{{- if .digest -}}{{ .repository }}@{{ .digest }}{{- else -}}{{ .repository }}:{{ .tag }}{{- end -}}
{{- end -}}

{{- define "opennebula-csi.validationControllerSelectionEnv" -}}
{{- $root := .root -}}
{{- $sharedRefsOnly := .sharedRefsOnly -}}
{{- $keys := list "ONE_CSI_ALLOWED_DATASTORE_TYPES" "ONE_CSI_DATASTORE_SELECTION_POLICY" "ONE_CSI_FEATURE_GATES" -}}
{{- $shared := include "opennebula-csi.driverCommonEnv" (dict "context" $root "component" "controller") | fromYamlArray -}}
{{- $inventory := (get $root.Values "inventoryController") | default dict -}}
{{- $inventoryRefs := list -}}
{{- $sharedRefs := list -}}
{{- $sharedSecretRefs := list -}}
{{- range $entry := $root.Values.driver.env -}}
  {{- $env := include "opennebula-csi.normalizedEnv" $entry | fromYaml -}}
  {{- $ref := get $env "valueFrom" -}}
  {{- $secret := and (kindIs "map" $ref) (eq (len $ref) 1) (get $ref "secretKeyRef") -}}
  {{- if and $secret (not (get $env "value")) -}}
    {{- $sharedSecretRefs = append $sharedSecretRefs (dict "name" (get $secret "name") "key" (get $secret "key") "optional" (default false (get $secret "optional"))) -}}
  {{- end -}}
{{- end -}}
{{- range $index, $entries := list $shared ((get $inventory "extraEnv") | default list) -}}
  {{- range $entry := $entries -}}
    {{- $env := include "opennebula-csi.normalizedEnv" $entry | fromYaml -}}
    {{- $ref := get $env "valueFrom" -}}
    {{- if and (kindIs "map" $ref) (eq (len $ref) 1) (get $ref "configMapKeyRef") (not (get $env "value")) -}}
      {{- $key := pick (get $ref "configMapKeyRef") "name" "key" -}}
      {{- $inventoryRefs = append $inventoryRefs $key -}}
      {{- if eq $index 0 -}}{{- $sharedRefs = append $sharedRefs $key -}}{{- end -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- $controller := concat $shared ($root.Values.controller.extraEnv | default list) -}}
{{- $aliases := list -}}
{{- range $key := $keys -}}
  {{- $name := replace "ONE_CSI_" "ONE_CSI_VALIDATION_CONTROLLER_" $key -}}
  {{- $entries := list -}}
  {{- range $entry := $controller -}}
    {{- if eq $entry.name $key -}}
      {{- $env := include "opennebula-csi.normalizedEnv" $entry | fromYaml -}}
      {{- $value := get $env "value" -}}
      {{- $ref := get $env "valueFrom" -}}
      {{- $configMap := and (kindIs "map" $ref) (eq (len $ref) 1) (get $ref "configMapKeyRef") -}}
      {{- $secret := and (kindIs "map" $ref) (eq (len $ref) 1) (get $ref "secretKeyRef") -}}
      {{- $alias := dict "name" $name "value" "unverified" -}}
      {{- $authorizedRefs := $inventoryRefs -}}
      {{- if or $sharedRefsOnly (eq $key "ONE_CSI_FEATURE_GATES") -}}
        {{- $authorizedRefs = $sharedRefs -}}
      {{- end -}}
      {{- $allowedConfigMap := and $configMap (has (pick $configMap "name" "key") $authorizedRefs) -}}
      {{- $allowedSecret := and $secret (has (dict "name" (get $secret "name") "key" (get $secret "key") "optional" (default false (get $secret "optional"))) $sharedSecretRefs) -}}
      {{- if and (not $value) (or $allowedConfigMap $allowedSecret) -}}
        {{- $alias = dict "name" $name "valueFrom" $ref -}}
        {{- if (get (or $configMap $secret) "optional") -}}
          {{- if not $entries -}}{{- $entries = list (dict "name" $name "value" "") -}}{{- end -}}
        {{- else -}}
          {{- $entries = list -}}
        {{- end -}}
      {{- else -}}
        {{- if and (not (hasKey $env "valueFrom")) (kindIs "string" $value) (not (regexMatch "\\$\\([^)]*\\)" (replace "$$" "_" $value))) -}}
          {{- $_ := set $alias "value" $value -}}
        {{- end -}}
        {{- $entries = list -}}
      {{- end -}}
      {{- $entries = append $entries $alias -}}
    {{- end -}}
  {{- end -}}
  {{- if not $entries -}}{{- $entries = list (dict "name" $name "value" "") -}}{{- end -}}
  {{- $aliases = concat $aliases $entries -}}
{{- end -}}
{{- toYaml $aliases -}}
{{- end -}}

{{- define "opennebula-csi.preflightSecretRef" -}}
{{- if and (kindIs "map" .) (kindIs "string" .namespace) (kindIs "string" .name) -}}
{{- $namespace := trim .namespace -}}
{{- $name := trim .name -}}
{{- $dnsLabel := "[a-z0-9]([-a-z0-9]*[a-z0-9])?" -}}
{{- if and (le (len $namespace) 63) (regexMatch (printf "^%s$" $dnsLabel) $namespace) (le (len $name) 253) (regexMatch (printf "^%s([.]%s)*$" $dnsLabel $dnsLabel) $name) -}}
{{- printf "%s/%s" $namespace $name -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "opennebula-csi.preflightImage" -}}
{{- $image := .Values.preflight.image -}}
{{- if or $image.repository $image.tag (and .Values.preflight.failReleaseOnError $image.digest) -}}
{{- include "opennebula-csi.image" (dict "repository" (default .Values.image.repository $image.repository) "tag" (default .Values.image.tag $image.tag) "digest" (default "" $image.digest)) -}}
{{- else -}}
{{- include "opennebula-csi.image" .Values.image -}}
{{- end -}}
{{- end -}}
{{- define "opennebula-csi.reconcileImage" -}}
{{- $image := .Values.storageClassReconcile.image -}}
{{- if or $image.repository $image.tag -}}
{{- include "opennebula-csi.image" (dict "repository" (default .Values.image.repository $image.repository) "tag" (default .Values.image.tag $image.tag) "digest" (default "" $image.digest)) -}}
{{- else -}}
{{- include "opennebula-csi.image" .Values.image -}}
{{- end -}}
{{- end -}}

{{/* Revision is retained after truncation, independently of Chart.Version. */}}
{{- define "opennebula-csi.revisionName" -}}
{{- $suffix := printf "-%s-r%d" .component (int .root.Release.Revision) -}}
{{- $base := include "opennebula-csi.fullname" .root -}}
{{- printf "%s%s" (trunc (int (sub 63 (len $suffix))) $base | trimSuffix "-") $suffix -}}
{{- end -}}

{{- define "opennebula-csi.storageClassManifest" -}}
{{- $root := .root -}}
{{- $class := .class -}}
{{- $specHash := include "opennebula-csi.storageClassSpecHash" $class -}}
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: {{ $class.name }}
  annotations:
  {{- with $class.annotations }}
{{ toYaml . | nindent 4 }}
  {{- end }}
    storage-provider.opennebula.sparkaiur.io/chart-managed: "true"
    storage-provider.opennebula.sparkaiur.io/release-name: {{ $root.Release.Name | quote }}
    storage-provider.opennebula.sparkaiur.io/release-namespace: {{ (include "opennebula-csi.namespace" $root) | quote }}
    storage-provider.opennebula.sparkaiur.io/spec-hash: {{ $specHash | quote }}
    storage-provider.opennebula.sparkaiur.io/applied-spec-hash: {{ $specHash | quote }}
  labels:
    app.kubernetes.io/name: {{ include "opennebula-csi.name" $root }}
    app.kubernetes.io/instance: {{ $root.Release.Name }}
    app.kubernetes.io/managed-by: {{ $root.Release.Service }}
  {{- with $class.labels }}
{{ toYaml . | nindent 4 }}
  {{- end }}
provisioner: csi.opennebula.io
reclaimPolicy: {{ default "Delete" $class.reclaimPolicy }}
allowVolumeExpansion: {{ default false $class.allowVolumeExpansion }}
mountOptions:
{{- if $class.mountOptions }}
{{ toYaml $class.mountOptions | nindent 2 }}
{{- else }}
  []
{{- end }}
volumeBindingMode: {{ default "Immediate" $class.volumeBindingMode }}
{{- with $class.allowedTopologies }}
allowedTopologies:
{{ toYaml . | nindent 2 }}
{{- end }}
parameters:
{{- if $class.parameters }}
{{- range $key, $value := $class.parameters }}
  {{ $key }}: {{ printf "%v" $value | quote }}
{{- end }}
{{- else }}
  {}
{{- end }}
{{- end }}
