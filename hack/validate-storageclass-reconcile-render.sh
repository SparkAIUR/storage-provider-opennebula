#!/usr/bin/env bash
set -euo pipefail

CHART_DIR="${CHART_DIR:-helm/opennebula-csi}"
# Helm >= v3.14.0 is supported. Set STORAGECLASS_RECONCILE_EXPECTED_HELM_VERSION
# (for example, v3.21.4) to require an exact version as well.
export STORAGECLASS_RECONCILE_HELM="${HELM_BIN:-helm}"
export STORAGECLASS_RECONCILE_CHART_DIR
STORAGECLASS_RECONCILE_CHART_DIR="$(cd "${CHART_DIR}" && pwd)"
go test ./pkg/csi/driver -run '^TestStorageClassReconcileRenderContract$' -count=1
