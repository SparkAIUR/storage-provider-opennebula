# OpenNebula release compatibility

The current validation target is OpenNebula **7.4.2**. A compatibility record applies to one exact provider patch, the recorded artifacts and the named profile. RC4 remains archived for **7.4.0**. Qualifying 7.4.2 requires native evidence on that patch.

| Publication | Canonical CSI tag | Helm chart version | Immutable discovery reference | Record status |
| --- | --- | --- | --- | --- |
| RC4 on the 7.4.0 target | `v0.6.0-rc.4` | `0.6.0-rc.4` | `7.4.0-csi.0.6.0-rc.4` | `target-only` |
| Candidate built for the 7.4.2 target | `v0.6.0-rc.1.one.7.4.2` | `0.6.0-rc.1.one.7.4.2` | `7.4.2-csi.0.6.0-rc.1` | `target-only` |
| Stable after native qualification on 7.4.2 | `v0.6.0` | `0.6.0` | `7.4.2-csi.0.6.0` | `native-verified` |

A candidate record identifies the intended OpenNebula patch for the published artifacts. GitOps pins the exact Helm chart version and the OCI image digests for the driver and sidecars. Before approving those pins, operators separately verify the served chart package and its index entry against the recorded SHA-256 during release readback.

The profile `opennebula-74-upgrade/v1` follows the [native qualification contract](opennebula-74-upgrade.md). Detached disk growth and disk-path snapshots are excluded from positive support and retain their rejection tests. On 7.4.0, affected persistent SYSTEM/SELF growth and growth on reattach are guarded. The candidate record lists this as a further exclusion. The current stable gate still requires positive attached growth and ordinary reattach on the affected path, with verified capacity and data. A successful guard rejection cannot satisfy that gate. Stable also requires all other native results and separate ordered 24-hour observations for hpldb, hplsvc, and Bravo. Review the approved provider-version readback for each qualifying environment. The receipt must report the exact observed patch.

Use a provider-qualified discovery reference to locate its immutable record. `7.4.0-stable` is an optional mutable discovery channel for an exact 7.4.0 qualified release. Keep it out of GitOps pins, Helm versions, and the RC publication workflow. Before moving it, require protected approval of the existing destination, the new immutable record, the exact artifact digests, and the complete native contract. Read it back after an approved update and verify its destination against the record.

## Candidate tags and the OpenNebula target

A new candidate names its exact OpenNebula 7.4 patch in the tag `v<CSI version>-rc.<N>.one.<OpenNebula patch>`, for example `v0.6.0-rc.1.one.7.4.2`. The tag is valid SemVer. The chart version is the tag without `v`, and the chart `appVersion` and image tag are the tag itself. Published candidates keep their legacy `-rc.<N>` tags. The original `v0.6.0-rc.4` alone owns the published OpenNebula 7.4.0 RC4 discovery reference. Other legacy tags take their target from the approved readback, except that OpenNebula 7.4.2 with CSI 0.6.0 RC1 requires the provider-qualified tag.

Stable tags, stable chart versions, and the `qualified` chart channel never carry the suffix. `v0.6.0` stays `v0.6.0` whichever candidate it promotes, and its chart `appVersion` keeps the full candidate tag. The discovery reference drops the suffix because it already leads with the provider patch.

The [tag parser](../hack/release_version.py) is shared by the publication guard, native receipt validation, and the record helper:

- The [candidate guard](../hack/guard_candidate_publication.py) accepts both candidate forms and rejects the unpublished alias `v0.6.0-rc.4.one.7.4.0`. With `--stable` it accepts `vX.Y.Z` only.
- [Native receipt validation](../hack/upgrade_evidence.py) checks that the receipt's `providerVersion` is allowed for the candidate `chartVersion`. This check runs in `qualify` and applies to native qualification, stable promotion, and stable chart packaging. It enforces the same RC4 and RC1 target rules as compatibility record authoring and requires a valid candidate release version.
- The [record helper](../hack/release_compatibility.py) rejects a readback whose `openNebulaVersion` differs from the target in the tag. For stable, it also rejects a qualified candidate whose tag names a different patch than the readback and the native receipt.
- The candidate trigger `v*.*.*-rc.*`, [chart alignment](../hack/validate-chart-version-alignment.sh), and [stable chart packaging](../hack/promote_chart.py) accept the longer candidate version. Stable chart packaging takes the version prefix before `-rc.`.

SemVer orders `0.6.0-rc.1.one.7.4.2` above `0.6.0-rc.1` and below `0.6.0-rc.2` through `0.6.0-rc.4`. A version range or "latest candidate" lookup can therefore select an older 7.4.0 candidate. Pin the exact chart version.

## Read back the published release

Run these checks after the appropriate [candidate publication](../.github/workflows/release-csi.yaml) or [stable promotion](../.github/workflows/promote-csi.yaml) finishes. Record the exact workflow run and attempt, and confirm success, the expected workflow and event, the source commit, the release identity, and the required-reviewer environment approval. For stable, also verify the successful exact-head [native qualification](../.github/workflows/native-qualification.yaml) run and attempt referenced by the promotion. In the controlled workspace, retrieve the exact projected `candidate.json` and `native-projection.json` used by the promotion. If run, attempt, and artifact bytes cannot be tied to the protected execution, stop.

Define these functions in the Bash session used for readback and publication. They use authenticated `gh` and `jq`.

```bash
published_release_id() {
  jq -er --arg tag "$1" '
    select(.tag_name == $tag and .draft == false and (.published_at | type == "string" and length > 0)) |
    .id | select(type == "number" and . > 0 and floor == .)'
}

list_release_assets() {
  gh api --hostname github.com --paginate --slurp "repos/$repo/releases/$1/assets"
}

find_release_asset_id() {
  jq -er --arg name "$1" '
    if type != "array" or length == 0 or any(.[]; type != "array")
    then error("invalid release asset listing") else . end |
    [.[][] | select(.name == $name)] |
    if length == 0 then ""
    elif length == 1 and .[0].state == "uploaded"
    then .[0].id | select(type == "number" and . > 0 and floor == .)
    else error("ambiguous or incomplete release asset") end'
}

download_release_asset() {
  gh api --hostname github.com -H 'Accept: application/octet-stream' \
    "repos/$repo/releases/assets/$1"
}
```

Set `csi_tag`, `release_run`, `release_attempt`, `assets`, and `channel` from that readback. Use `candidates` for an RC or `qualified` for stable. Set `expected_image_digest` to the full OCI digest recorded for the reviewed candidate. Use a fresh local `assets` directory and run from a checkout with the verifier. The readback also needs `git`, `curl`, `cmp`, Docker Buildx, `python3`, `helm`, and `shasum`. The verifier rejects duplicate JSON members in both registry descriptors. Use the readback values only after the entire block succeeds. The tag fetch updates local `FETCH_HEAD` only.

```bash
(
  set -uo pipefail
  repo=SparkAIUR/storage-provider-opennebula
  chart=opennebula-csi-${csi_tag#v}.tgz
  pages=https://sparkaiur.github.io/storage-provider-opennebula/charts/$channel
  gh api --hostname github.com "repos/$repo/actions/runs/$release_run/attempts/$release_attempt" \
    --jq '{path,event,head_sha,conclusion,run_attempt}' || exit
  git fetch --no-tags origin "refs/tags/$csi_tag" || exit
  git rev-parse 'FETCH_HEAD^{commit}' 'FETCH_HEAD^{tree}' || exit
  release_id=$(gh api --hostname github.com "repos/$repo/releases/tags/$csi_tag" |
    published_release_id "$csi_tag") || exit
  asset_list=$(list_release_assets "$release_id") || exit
  required_assets=("$chart")
  if [ "$channel" = candidates ]; then
    required_assets+=(image.txt source-commit.txt source-tree.txt SHA256SUMS)
  else
    required_assets+=(qualification-summary.json)
  fi
  for asset in "${required_assets[@]}"; do
    asset_id=$(find_release_asset_id "$asset" <<< "$asset_list") || exit
    : "${asset_id:?missing required release asset}"
    download_release_asset "$asset_id" > "$assets/$asset" || exit
  done
  curl -fsSL "$pages/$chart" -o "$assets/served-chart.tgz" || exit
  cmp "$assets/$chart" "$assets/served-chart.tgz" || exit
  curl -fsSL "$pages/index.yaml" -o "$assets/index.yaml" || exit
  registry_digest() {
    docker buildx imagetools inspect "$1" --format '{{json .Manifest}}' > "$2" || return
    python3 hack/verify_registry_digest.py --expected "$expected_image_digest" "$2"
  }
  ghcr_digest=$(registry_digest "ghcr.io/sparkaiur/opennebula-csi:$csi_tag" "$assets/ghcr-manifest.json") || exit
  dockerhub_digest=$(registry_digest "docker.io/nudevco/opennebula-csi:$csi_tag" "$assets/dockerhub-manifest.json") || exit
  test "$ghcr_digest" = "$dockerhub_digest" || exit 1
  helm show chart "$assets/$chart" || exit
  shasum -a 256 "$assets/$chart" || exit
  printf 'GitHub release ID %s\nOCI index digest %s\n' "$release_id" "$ghcr_digest"
)
```

Match the publication attempt's head commit to the fetched tag commit. Confirm the matching `opennebula-csi` index entry has the exact version, served archive URL and digest. For stable, require the promoted digest to match the qualified image and retain the successful promotion chart-equivalence result. Confirm that the raw SHA-256 of `native-projection.json` and `provenance.projectedEvidenceSHA256` in the downloaded `qualification-summary.json` both match the `projection_sha256` approved for the qualification run. Confirm the projection's exact OpenNebula version against approved provider readback.

## Author and verify the record

Save `release-readback.json` in controlled storage with these fields. Replace the placeholders and example publication values with the observed values. Use the GitHub release ID printed by the readback for `publication.releaseId`. The `releaseId`, `runId`, and `runAttempt` fields take positive JSON integers. `chartSHA256` and `evidence.sha256` are lowercase hex without a `sha256:` prefix.

```json
{
  "csiTag": "v0.6.0-rc.4",
  "openNebulaVersion": "7.4.0",
  "profile": "opennebula-74-upgrade/v1",
  "exclusions": ["detached-disk-growth", "disk-snapshots", "affected-persistent-system-self-growth-reattach"],
  "sourceCommit": "<tag commit>",
  "sourceTree": "<tag tree>",
  "imageDigest": "sha256:<matching OCI index digest>",
  "chartSHA256": "<downloaded and served chart SHA-256>",
  "publication": {"releaseId": 123456789, "runId": 9876543210, "runAttempt": 1},
  "evidence": {"sha256": "<evidence SHA-256>"}
}
```

For a candidate, the helper derives the evidence URL from `publication`. Set `evidence.sha256` to the SHA-256 of the downloaded `SHA256SUMS` bytes. Include the affected SYSTEM/SELF exclusion only for a 7.4.0 candidate. For stable, change `csiTag` to `v0.6.0`, use only the first two exclusions, add the protected qualification `runId` and `runAttempt` to `evidence`, and set `evidence.sha256` to the raw-byte SHA-256 of `native-projection.json`. An authenticated reviewer approves the exact readback file hash in the protected release record after verifying the scope, authenticity, and publication checks. Retrieve `approved_readback_sha256` from that approval.

The authoritative discovery location is the asset named `release-compatibility-<discovery-reference>.json` on the canonical GitHub Release identified by the approved `publication.releaseId`. For every retry, recover the original approval and exact readback bytes from controlled storage. Use the original release ID and discovery reference for lookup even when retrying from a fresh directory. Stop if the release identity, scope, or evidence has changed.

After protected approval, run the following Bash block from a checkout containing the helper. It uses the functions above, authenticated `gh`, `jq`, and `uv` with Python 3.9 or newer. Set `readback` to the path of the approved `release-readback.json` in controlled storage. Set `records` and `published_records` to separate existing local directories and use an empty `published_records` for each readback. For stable, set `qualification` to the controlled directory containing the verified qualification artifact.

```bash
(
  set -uo pipefail
  repo=SparkAIUR/storage-provider-opennebula
  if [ "$channel" = qualified ]; then
    set -- --qualification "$qualification"
  else
    set --
  fi
  compatibility_record() {
    uv run --no-project --with PyYAML==6.0.3 python hack/release_compatibility.py \
      --readback "$readback" --approved-readback-sha256 "$approved_readback_sha256" \
      --release-assets "$assets" "$@"
  }

  record_path=$(compatibility_record author --record-dir "$records" "$@") || exit
  record_name=${record_path##*/}
  csi_tag=$(jq -er '.csiTag' "$record_path") || exit
  release_id=$(jq -er '.publication.releaseId' "$record_path") || exit
  release_path=repos/$repo/releases/$release_id

  lookup_record_asset() {
    list_release_assets "$release_id" | find_release_asset_id "$record_name"
  }

  asset_id=$(lookup_record_asset) || exit
  current_release_id=$(gh api --hostname github.com "$release_path" |
    published_release_id "$csi_tag") || exit
  test "$current_release_id" = "$release_id" || exit 1
  if [ -z "$asset_id" ]; then
    if ! gh api --hostname github.com --method POST --silent \
      "https://uploads.github.com/$release_path/assets" \
      -H 'Content-Type: application/octet-stream' --raw-field "name=$record_name" \
      --input "$record_path"; then
      printf '%s\n' 'Upload failed. Checking whether an identical asset was published.' >&2
    fi
    asset_id=$(lookup_record_asset) || exit
  fi
  : "${asset_id:?expected a published compatibility asset}"
  download_release_asset "$asset_id" > "$published_records/$record_name" || exit
  compatibility_record verify --record-dir "$published_records" "$@"
)
```

A failed or ambiguous lookup stops publication. If the exact asset already exists, the block verifies its bytes against the approved readback and skips the upload. A confirmed absence permits a create-only upload to the approved release ID after confirming its published state and tag. GitHub CLI takes the request body and its length from the generated file. Readback after the upload attempt also covers a concurrent publisher winning the race for the same asset name. Retries succeed only when the downloaded bytes match. Keep earlier assets in place and send changed release identity, scope, source, digests, run attempt or evidence back for review. A changed artifact needs fresh custody and native qualification before any stable claim. See the [GitHub release asset API](https://docs.github.com/en/rest/releases/assets) and [`gh api` file input](https://cli.github.com/manual/gh_api).

The helper checks local bytes, exact identity and version, and the complete native contract for stable through the allowlisted projection. Protected operators and workflows authenticate approvals, workflow runs, artifact origin, runtime version, and the actual native test results. Local fixtures cannot provide those facts. Keep credentials, restricted native receipts and restricted candidates in their approved storage. Only the projection described below enters GitHub.

## Native qualification evidence custody

The detailed `OpenNebulaNativeQualification/v1` receipt and its candidate are restricted. They hold raw cluster readback, HelmRelease values, ControllerRevisions, workload configuration, node names, UIDs, commands, private artifact URIs and operator identity. They stay in operator custody and are never workflow inputs, workflow artifacts or release assets.

Run the local projection in the controlled workspace before dispatch. Use a fresh output directory for each run.

```bash
python3 hack/upgrade_evidence.py project \
  --candidate restricted/candidate.json --evidence restricted/native.json \
  --candidate-output public/candidate.json --evidence-output public/native-projection.json \
  > public/reviewed-hashes.json
```

`project` first validates the restricted receipt against the complete stable contract, including the exact provider patch. It writes two compact JSON files without trailing newlines. If either output cannot be created, the command leaves existing files intact and removes any output it created. On success it prints a JSON object with the raw-byte `restricted_evidence_sha256` and `projection_sha256`. The [projection](../hack/qualification_projection.py) keeps only what stable validation consumes:

- Exact source commit and tree, exact OCI image pins, the release version, the provider patch, fixed cluster labels, typed status counters, readiness and observation timestamps. Kubernetes versions are reduced to `v<major>.<minor>`. The full `gitVersion`, including its patch and any prerelease or build identifiers, stays in restricted custody. The public allowlist excludes pod deletion timestamps.
- Opaque per-receipt aliases such as `uid-3`, `node-2` and `revision-1` in place of cluster, workload and pod UIDs, daemonset pod node names, revision hashes and the quarantine inventory. The projection omits controller and inventory pod placement. Aliases are assigned in a fixed order, so projecting the same receipt twice gives identical bytes. Ownership, equality, uniqueness and coverage checks keep their meaning.
- The candidate node revision, pod revision labels for the node DaemonSet and controller StatefulSet, the ReplicaSets needed to verify captured control-pod ownership, and controller owner references. Inventory pods use ownership and readiness evidence.
- Runtime image IDs normalized to `<candidate repository>@<runtime digest>` after the [runtime image evidence check](opennebula-74-upgrade.md#runtime-image-evidence).
- Hashes in place of commands and artifact URIs: `commandsSHA256` and `artifactURISHA256`. Before hashing, restricted validation requires absolute artifact URIs without whitespace. Operators verify artifact immutability. `backendReceiptsSHA256` is kept as is.
- `restrictedEvidenceSHA256`, the raw-byte hash of the restricted receipt, and `restrictedCandidateSHA256`, the candidate hash that receipt approved.

Use the exact files emitted by `project`. For the existing OpenNebula 7.4.2 RC1, `workflow_ref` identifies the separately reviewed, protected workflow ref. Set it only after that workflow and its environment protections are configured. Other candidates still require a workflow ref at their qualified commit. This block copies them to a private temporary directory and validates the copies. It checks the size of the combined ref and four workflow inputs before submitting the same bytes and reviewed hashes. Any failed read or validation stops the dispatch.

```bash
(
  set -euo pipefail
  stage=$(mktemp -d)
  trap 'rm -rf -- "$stage"' EXIT
  cp public/{candidate.json,native-projection.json,reviewed-hashes.json} "$stage/"
  inputs=$(python3 hack/upgrade_evidence.py qualify --public \
    --dispatch-ref "${workflow_ref:?set the protected workflow ref}" \
    --approval-file "$stage/reviewed-hashes.json" \
    --candidate "$stage/candidate.json" --evidence "$stage/native-projection.json") || exit
  gh workflow run native-qualification.yaml --ref "${workflow_ref:?set the protected workflow ref}" --json <<< "$inputs"
)
```

Before approving the protected run, rerun `project` independently from the restricted originals in custody, using the qualified source and new output paths. Compare both locally reproduced hashes with the exact inputs of that run. Hashes computed only from the submitted payload do not establish custody. If either input cannot be independently checked, withhold approval. The runner cannot stop an operator from pasting private data at dispatch time. Reviewers must verify the exact workflow commit as well as the candidate commit. The candidate commit comes from the projected evidence and must match the approved RC1 release.

For RC1 qualification from a separate workflow commit, the verifier fetches the exact prerelease tag and reads its committed chart metadata using Git objects. It pins the approved commit, tree, published chart SHA-256 and driver OCI index digest. It checks the chart release asset, both registry indexes by digest and any reported driver platform digests. The runner executes the workflow and verifier from the protected ref.

Stable qualification and chart packaging require the inventory controller pin, when present, to match the CSI driver pin exactly, including repository and digest. The chart uses that single reference for both components. The controller and inventory workloads must each have a positive replica count that matches both the ready replicas and the observed pods. The inventory Deployment must also report that many updated replicas at the observed generation. Stable validation requires distinct, nonempty cluster UIDs across the three reports and distinct, nonempty pod UIDs across the node, controller and inventory pods in each report. Each counted pod must be running, report Kubernetes `Ready=True`, and have no deletion timestamp. Each declared container must have exactly one ready runtime status. The Flux HelmRelease must report the candidate's canonical chart version.

[Native qualification](../.github/workflows/native-qualification.yaml) reads all four values from the dispatch event without altering the projected bytes. `qualify --public` rechecks the reviewed projection hash, the restricted receipt binding, and the projected candidate binding. It rejects duplicate JSON members, enforces an exact-key allowlist with typed values at every level and requires all three ordered cluster observations. Rejection messages omit submitted values. After validation, the workflow uploads only `candidate.json` and `native-projection.json`. New projections retain image pins used by qualifying workloads or required by stable chart packaging. They retain only platform digests observed by those workloads. The restricted originals and both custody hashes cover the full inputs. Reviewer access to the exact hosted run inputs remains unverified.

[Stable promotion](../.github/workflows/promote-csi.yaml) requires exactly those two regular files from the trusted qualification run. It revalidates the projection and candidate binding before writing `qualification-summary.json` (`OpenNebulaNativeQualificationSummary/v1`). The summary holds source identity, the provider patch, image pins, per-cluster observation windows and gate results, the qualification run ID and four provenance hashes. Promotion computes `projectedEvidenceSHA256` from the workflow artifact bytes for [release readback](#read-back-the-published-release). Before copying the image, the publication guard requires the release and both registry tags to be absent. Promotion verifies the exact `.digest` from each registry's structured Buildx manifest descriptor. The stable GitHub release initially attaches only the summary and the stable chart. A stable compatibility record cites the projection with evidence kind `OpenNebulaNativeQualificationProjection/v1`.

The [chart packaging helper](../hack/promote_chart.py) accepts the projected pair or the restricted pair for local use in custody. It requires the exact qualified commit and tree with a clean tracked worktree. It reads the chart files from the qualified Git tree and checks the committed chart version and `appVersion` before rendering.

Stable promotion stays on hold until operators can produce the restricted receipt in custody, dispatch native qualification with its projection, and close these release gates.

The hosted promotion workflow blocks the verified `v0.6.0-rc.1.one.7.4.2` candidate before registry login, tag creation, GitHub release creation, or qualified index publication. Environment approval and a projection that fits the dispatch limit do not lift this hold. A separately reviewed release-workflow change must close the gates below and approve the exact source and artifact binding before it lifts the hold. Protected RC publication and offline evidence validation and chart packaging are separate.

- **Open release-workflow blocker.** In the full three-cluster fixture, both the single-controller configuration with the snapshotter enabled and the three-replica configuration with the snapshotter disabled exceed the inline workflow dispatch limit. Keep the full projection in custody. Stable promotion for oversized projections stays on hold until the qualification workflow can carry the complete evidence. Prerelease publication does not dispatch native qualification. The separate workflow commit is approved for qualification of existing RC1. Stable promotion still checks out and targets the exact candidate commit. Supporting promotion from a separate workflow commit requires its own reviewed provenance binding and a change to the stable hold. [GitHub Actions input limits](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#onworkflow_dispatchinputs)
- **Open evidence schema decision.** `capturedAt` marks the start of workload collection for rollout freshness. Operators must complete the final readback well inside the observation window. Enforcing completion within the window requires coordinator approval to record both collection start and completion times.
- Reviewers must be independent of the dispatcher for native qualification and stable promotion. The current environment checks require configured reviewers and do not enforce that separation. The coordinator must approve how to enforce independent approval.
- The coordinator must approve a projection contract that binds counted inventory pods to the ReplicaSet for the current Deployment template. Deployment ownership and updated replica counts alone leave the pod-to-template relationship unverified.
- The coordinator must approve a stable qualification evidence contract that binds the deployed chart bytes in every qualifying cluster to the published candidate chart SHA-256. The [private hpldb candidate rollout check](opennebula-742-candidate.md#supervised-hpldb-rollout) already verifies its staged Flux HelmChart artifact digest.
- Release owners must decide how to serialize chart Pages publication so concurrent runs cannot leave an immutable release without its chart index entry.
- Earlier refs still define the previous native qualification and promotion workflows, which accepted raw receipts and attached them to releases. Until the protected environments limit which refs they accept, dispatch only from the corrected ref, and have reviewers refuse runs from legacy refs. The coordinator must approve the deployment ref policy.
- If stable promotion writes a registry tag and then fails before it creates the GitHub release, a rerun stops at the no-overwrite guard. A continuation path would verify existing tags, write only missing ones and keep the guard, and needs coordinator approval of the continuation policy.

The implementation and docs owner will decide the publication scope of historical lab evidence. Earlier dispatch inputs and artifacts are outside what source changes can clean up.
