# Repository Guidance (`AGENTS.md`)

## Active Target and Branching Convention

- **Active OpenNebula compatibility target**: **OpenNebula `7.4.2`** (including numeric package-revision variants such as `7.4.2-1`).
- **Release / maintenance branching pattern**: `v<opennebula-host-version>` (for example, `v7.4.2`).
- **Toolchain**: Go `1.27.4`, Helm `3.21.4` (`bin/helm-v3.21.4`), `golangci-lint` `2.15.0` (`bin/golangci-lint-v2.15.0`).

## Architecture Overview

- **Controller (`--nodeid=""`) vs. Node (`--nodeid=<node>`) separation**:
  - Only controller mode requires `ONE_XMLRPC` + `ONE_AUTH`, initializes OpenNebula volume providers, and registers `ControllerServer`.
  - Node DaemonSet pods receive neither `ONE_AUTH` nor `ONE_XMLRPC`, validate CephFS secret/mount inputs strictly, write session/credential files atomically, and resolve CephFS recovery monitors via Kubernetes `OpenNebulaDatastore` CRs or persisted node session files.
- **Root Go module vs. E2E submodule**:
  - Root `go.mod` holds the controller, node plugin, config, inventory controller, and CLI packages.
  - Heavy cluster/E2E dependencies (`docker/docker`, `cluster-api`, `kind`, `kubectl`) live exclusively in the `pkg/csi/test/e2e` submodule (`pkg/csi/test/e2e/go.mod`, gated by `//go:build e2e`). Do not pull those dependencies back into root `go.mod`.
- **RBAC & Chart invariants**:
  - Namespace-scoped `configmaps`, `leases`, and validation resources (`jobs`, `pods`, validation PVCs) stay in `Role`/`RoleBinding`, not `ClusterRole`.
  - Node ServiceAccount keeps only point `get` on `persistentvolumeclaims` (required by `TestNodePluginKeepsOnlyPointClaimReads`), `get, list` on `persistentvolumes`, `list` on `pods`, and `get, list` on `opennebuladatastores`.
  - `helm/opennebula-csi/templates/last-node-preference-webhook.yaml` must keep the single literal `{{- $existing := lookup "v1" "Secret" $namespace $secretName -}}` line in the auto-gen fallback branch for `hack/promote_chart.py` compatibility.
  - Keep all eight `azure/setup-helm@v4` installers across five workflows pinned to `version: v3.21.4` (`hack/test_strict_evidence.py`). `native-qualification.yaml` has no Helm step.
- **Spark CI** uses `spark-ci` for CI and release verification (six driver race shards), `spark-build` for staging and `spark` for qualification and promotion. Go jobs pin `go-version: '1.27.4'` and `GOTOOLCHAIN: local`.

## Verification Commands

- Go tests & race suite: `go test -race -count=1 ./pkg/csi/config/... ./cmd/... ./pkg/csi/driver/...`
- Go vet & lint: `go vet ./... && make lint`
- E2E submodule compile check: `(cd pkg/csi/test/e2e && go test -tags=e2e -c -o /dev/null .)`
- Helm lint: `helm lint helm/opennebula-csi --set credentials.inlineAuth=oneadmin:password --set oneApiEndpoint=http://localhost:2633/RPC2`
- Evidence & promotion unit tests: `uv run --no-project --with PyYAML==6.0.3 python -m unittest discover -s hack -p 'test_*.py'`
