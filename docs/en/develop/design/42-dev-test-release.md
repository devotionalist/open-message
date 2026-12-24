# Development, test, and release norms

> Language: [中文](../../../zh/develop/design/42-dev-test-release.md) | **English**

This file is the product-level process gate for **open-message (OM), open-ledger (OL), and every related library**.  
Implementation qualities: [30](./30-engineering-quality.md). OM test layers: [31](../../zh/test/31-test-strategy.md). OL in-repo development: [open-ledger development.md](https://github.com/devotionalist/open-ledger/blob/main/docs/en/development.md).  
On conflict: runtime invariants follow 00 and the domain chapters; this file governs how we change, test, and ship.

---

## 0. Why this is reasonable

| Question | Answer |
|---|---|
| Problem | OM and OL live in separate repos, and official SDKs live in still more repos. Without one versioning, compatibility matrix, and release order, install scripts can mix unmatched images and clients |
| Choice | SemVer; Git tag `vX.Y.Z`; every GA release writes an OM↔OL↔SDK↔Meta compatibility matrix; storage and messaging ship as a coupled pair; RC verification before GA. Practices follow Kafka compatibility matrices, Pulsar pinning a BookKeeper version, etcd/Tokio SemVer and patch discipline, and Kubernetes RC plus component skew |
| Rejected | Each repo shipping only `latest` with no matrix; treating trunk as the production version; overwriting a published tag |
| Cost | One product release must check several repo HEADs, image digests, and client tags together |
| Acceptance | Release notes include the matrix and digests; `X.Y.Z` image tags are immutable; default-branch CI is green; customer promises stay within [23](./23-producer-idempotency.md) / [33](./33-customer-usage.md) |

---

## 1. Scope: repositories and artifacts

### 1.1 Public repositories

| Role | Repository | Default branch | Artifacts required by this spec |
|---|---|---|---|
| Messaging | [open-message](https://github.com/devotionalist/open-message) | `main` | Git tag, GitHub Release, Hub `jinopen/open-message` |
| Ledger store | [open-ledger](https://github.com/devotionalist/open-ledger) | `main` | Git tag, GitHub Release, Hub `jinopen/openledgerd`, `jinopen/openledger-autorecovery` |
| Official OM SDK | [open-message-client-go](https://github.com/devotionalist/open-message-client-go) | `main` | Git tag `vX.Y.Z` (Go module) |
| Official OM SDK | [open-message-client-rust](https://github.com/devotionalist/open-message-client-rust) | `main` | Git tag; `Cargo.toml` version matches the tag |
| OL client | [open-ledger-client-go](https://github.com/devotionalist/open-ledger-client-go) | `main` | Git tag `vX.Y.Z` |
| OL client | [open-ledger-client-rust](https://github.com/devotionalist/open-ledger-client-rust) | `main` | Git tag; crate version matches the tag |

Official SDKs and OL clients support **Go / Rust only**. Java / TypeScript clients are outside this product’s support scope: no required public repo, CI, tag, or compatibility-matrix row. Any remaining local directories are out-of-scope drafts and must not be claimed as released.

Meta currently uses upstream `oxia/oxia`. Release notes must record the tag or digest actually pulled. The local `open-meta` tree is not a published OM/OL product library.

### 1.2 Out-of-scope drafts

| Path | Status |
|---|---|
| `open-message-client-java`, `open-message-client-typescript` | Unsupported. Must not appear as official SDKs or in the compatibility matrix |
| `open-ledger-client-java`, `open-ledger-client-ts` | Unsupported. Must not appear as OL client matrix rows |

### 1.3 Where the version lives

| Artifact | Version field | Git tag |
|---|---|---|
| OM / OL Rust workspace | `[workspace.package] version` | `vX.Y.Z` |
| Rust clients | `[package] version` | `vX.Y.Z` |
| Go clients | No separate version file; the tag is the version | `vX.Y.Z` |
| Hub images | No crate version; the image tag | Same `X.Y.Z` as the matching server repo |

The SemVer string is `X.Y.Z`. Git tags use the common `vX.Y.Z` prefix. Wire-frame `ver` (currently `1`, see [21](./21-wire-protocol.md)) is the **protocol version** and is numbered separately from product `X.Y.Z`.

---

## 2. Development norms

### 2.1 Branches

| Branch | Use |
|---|---|
| Default branch `main` | Unified across every related repo. Day-to-day work. Must stay buildable and green on the default tests |
| `release-X.Y` | Cut only when two product lines must be maintained. During `0.x` with only the latest GA supported, patches may land on the default branch and then be tagged |
| Feature / PR branches | Short-lived. Rebase or merge the default branch before merge |

After `1.0`, if two minors are supported at once, follow etcd: new features land on the default branch; supported `release-X.Y` branches receive only bug and security backports.

### 2.2 Design first

1. Protocol, delivery semantics, OM↔OL contract, or customer-promise changes: update `docs/zh/develop/design/*` (and the English mirror) before code.
2. If the design is incomplete, open a gap against L1/L2/L3. Do not invent semantics in the implementation.
3. New conclusions land in the design body. Chat is not authoritative.
4. Customer docs stay aligned with [23](./23-producer-idempotency.md), [33](./33-customer-usage.md), and [user/](../../zh/usage/user/). Default delivery is **at-least-once**.

### 2.3 Code

| Rule | Requirement |
|---|---|
| Language | Source identifiers, comments, and log templates are English. `docs/` may be Chinese |
| Contract strings | Protocol types, error codes, JSON keys, HTTP paths, and status literals use named constants |
| Method docs | Public and non-trivial private methods state purpose, steps, inputs/outputs, failures, and invariants |
| OM implementation | Follow [30](./30-engineering-quality.md) §5 PR checklist |
| OL implementation | Follow OL `development.md`: journal fsync, Conflict/Fenced, clippy `-D warnings` |
| SDKs | Connect only to Proxy; retries and error classes follow [21](./21-wire-protocol.md). SDKs must not depend on cluster-internal Admin keys |

### 2.4 Commits and pull requests

- Commit messages are complete English sentences that say **why** the change exists, matching this repo’s history.
- One PR does one reviewable thing. etcd’s preference for small PRs applies here.
- A PR includes motivation, the design chapter or gap id, and test evidence.
- Do not push unreviewed breaking changes straight to the default branch. The releaser creates release tags.
- Do not commit unless asked. Diagnostic directories, local binaries, and `tmp/ops-records/` stay out of git.

### 2.5 Review

At least check:

```text
[ ] Design/gap updated, or confirmed that semantics did not change
[ ] Tests that default-branch CI will run are already green locally
[ ] No magic strings and no non-English identifiers on the touched surface
[ ] Customer promises stay within the milestone
[ ] Cross-repo: if a public API, wire protocol, or OL client changed, list the repos that must ship together
```

### 2.6 Local builds and cluster images

- The host may run `cargo test` and Go unit tests.
- **Linux binaries and k8s images** are built in Docker inside the Colima VM. Reuse existing cargo / apt / base-image caches. Do not prune caches or base images as part of a normal rebuild.
- Image build entry: `scripts/k8s-publish-images.sh`. Images must pack `cargo --release` artifacts.
- Toolchain: GitHub CI currently uses `dtolnay/rust-toolchain@stable`; image compiles currently use `rust:1.99-bookworm`. A toolchain change must be written into the release notes. No separate MSRV is published yet.

### 2.7 Cross-repo dependencies

Release order (depended-on repos first, following Tokio’s rule that path deps become published versions before release):

```text
1. open-ledger (server + in-process semantics)
2. If the public OL client API changed: open-ledger-client-go / rust
3. open-message (Broker depends on open-ledger-client-rust)
4. If the OM wire protocol or SDK behavior changed: open-message-client-go / rust
5. Push Hub images, write the compatibility matrix, publish GitHub Releases
```

Path / sibling checkouts are allowed during development. A GA OM image must build from **already tagged** OL client and OL server sources. Uncommitted sibling worktrees must not be packed into a GA image.

---

## 3. Test norms

A lower layer that fails must not be hidden by a higher layer that happened to pass. Authoritative layers: OM uses [31](../../zh/test/31-test-strategy.md); OL uses [test-taxonomy.md](https://github.com/devotionalist/open-ledger/blob/main/docs/en/deploy/test-taxonomy.md).

### 3.1 Minimum gate per repository

| Repository | PR / merge to default branch (`.github/workflows/ci.yml`) | Additional before product GA |
|---|---|---|
| open-message | `cargo test` of the listed packages plus bin builds. Protocol/Broker/Proxy changes also run the PR smoke in [31](../../zh/test/31-test-strategy.md) | `scripts/k8s-client-api-gate.sh`; one recorded run of the fixed shape in [31 §6.0](../../zh/test/31-test-strategy.md); matrix SDKs Produce→Consume→Ack through Proxy |
| open-ledger | `cargo fmt --all -- --check`; `cargo clippy --workspace --all-targets -- -D warnings`; `cargo test --workspace` | Under-traffic items required by the OL fault matrix for the current milestone; Bookie + AR images can start |
| open-message-client-go | `go test ./...`; `go test -race ./...` | Against the GA Proxy: Lookup, Produce, Consume, Ack |
| open-message-client-rust | `cargo test` | Same |
| open-ledger-client-go | `go test ./...` (without `-tags=integration`) | Against the GA Bookie: at least one append / read / fence / recover integration path |
| open-ledger-client-rust | `cargo test` | Same |

Each of the six public product repos runs the CI row above. Java / TypeScript clients are out of support scope and have no CI gate. Integration tests (Go `-tags=integration`, cluster scripts) belong to RC / GA, not default PR CI. **Product GA must not rely on OM CI alone.**

### 3.2 How far to test

| When | Required |
|---|---|
| Every PR | That repo’s units (plus OM flow smoke already required) |
| Merge to default branch | That repo’s CI or the local equivalent is green |
| Product RC | OM integration smoke (through Proxy); OL Bookie Ready; matrix SDK produce/consume |
| Product GA | RC gates + client under-traffic gate (G-API) + release-note matrix |
| Patch | Failed-case regression + that repo’s units; write-path or Recover patches also run the matching fault items |

Throughput numbers compare only against the fixed shape in [31 §6.0](../../zh/test/31-test-strategy.md). A single-node Colima hostPath cluster is **not** proof of multi-failure-domain production.

### 3.3 Honesty

- A send without Receipt is uncertain. Tests must not record it as success or as confirmed loss.
- Default delivery is at-least-once. Cross-failover dedup follows the [23](./23-producer-idempotency.md) stage; testing the wrong stage is a failure.
- Coverage numbers, a single manual click-through, or produce-only load are not release evidence by themselves.

---

## 4. Versioning and compatibility

### 4.1 `0.y.z` (current)

SemVer: major version 0 means initial development; the public API is not promised stable. This product still applies a stricter internal rule:

| Change | Version |
|---|---|
| Bug fix, docs, no external behavior change | `0.Y.Z+1` |
| New feature, or an intentional incompatible change | `0.Y+1.0`, and the matrix states whether SDK / OL must move with it |
| Wire `ver` increment, or removal of a frame that old clients still send | Must bump minor (`0.x`) and write a migration; after `1.0` this is a major |

`1.0.0` requires that the customer SDK API and wire protocol are ready for a SemVer promise, and that the compatibility window is in the user docs. Until then, do not describe `0.x` as a stable API.

### 4.2 Compatibility matrix (required on every GA)

Release notes must include this table, matching [32 §2.1](./32-operations.md):

| Component | Version / digest |
|---|---|
| open-message | `X.Y.Z` + git SHA + `jinopen/open-message:X.Y.Z` digest |
| open-ledger | `X.Y.Z` + git SHA + bookie / AR digests |
| OM SDK Go / Rust | tag, or an explicit “this product release did not tag the SDK; compatible commit SHA” |
| OL client (if this release requires it) | same |
| Meta | `oxia/oxia` tag or digest |
| Wire `ver` | currently supported frame version |
| Delivery promise | matches [user/delivery-semantics.md](../../zh/usage/user/delivery-semantics.md) |

Allowed skew must be written down. Combinations that are not listed are **unsupported for mixed-run**. Rolling order is in [32 §10](./32-operations.md) and [rolling-upgrade.md](../../zh/usage/ops/runbooks/rolling-upgrade.md).

### 4.3 Support window

| Stage | Support |
|---|---|
| `0.x` | Only the **latest** GA minor. Earlier `0.x` lines have no patch promise |
| After `1.0` | Current minor and the previous minor; patches land only on still-supported lines |

A security fix may exceptionally ship on an older line; the notes must say so.

### 4.4 Immutable artifacts

Published `vX.Y.Z` and Hub `X.Y.Z` **must not be overwritten**. Fixes ship as a new PATCH. `:latest` and `:git-sha` may move or be added, but production installs should pin `X.Y.Z` or a digest.

---

## 5. Release norms

### 5.1 Product version and repo versions

The external product version (install docs, Release title) follows **open-message `X.Y.Z`**. For the same product GA, open-ledger uses the **same** `X.Y.Z`. SDKs and OL clients keep their own SemVer, and must appear in that product version’s matrix.

### 5.2 RC

For `0.Y.0` and any release that changes the wire protocol or OL contract:

1. Freeze that version’s scope on the default branch; only blocking fixes land.
2. Tag `vX.Y.Z-rc.N` on the related repos; images `X.Y.Z-rc.N`.
3. Run the RC/GA gates in §3.2 against the RC images.
4. On failure, cut `rc.(N+1)`. Do not retag a failed RC as GA.
5. After pass, tag GA `vX.Y.Z`, retag images as `X.Y.Z`, and move `latest`.

A PATCH that only fixes bugs, and whose matrix says the SDK/OL contract is unchanged, may skip RC, but still runs that repo’s units plus Proxy smoke.

The first `0.1.0` cut did not use RC and was later withdrawn. The next release follows this section.

### 5.3 GA steps

```text
1. Confirm each repo default branch is clean and the intended SHA is on origin
2. Confirm depended-on repos are already tagged, in §2.7 order
3. Run §3.2 GA gates; keep records in tmp/ops-records/ (not in docs)
4. Build and push linux/amd64 --release images; record digests
5. Create annotated tags vX.Y.Z on each repo and push
6. GitHub Release: notes, matrix, digests, install command pinned to X.Y.Z, known limits
7. If needed, change the install default from latest to that X.Y.Z (a separate change; do not rewrite a published tag)
```

Install example:

```bash
OM_IMAGE_TAG=X.Y.Z OL_IMAGE_TAG=X.Y.Z ./scripts/k8s-install.sh
```

### 5.4 Image tags

| tag | Meaning |
|---|---|
| `X.Y.Z` | Immutable GA |
| `X.Y.Z-rc.N` | Candidate; not a production default |
| `<git-sha>` | Immutable build pointer |
| `latest` | Points at current GA and may move; docs must also give a pinned install |

Only **linux/amd64** is published today. Adding an architecture requires a release-note and install-doc change first.

### 5.5 Minimum release-note contents

- Purpose of this release (new capability or fix)
- Compatibility matrix (§4.2)
- Upgrade and rollback pointers (rolling-upgrade runbook)
- Delivery semantics and milestone (do not over-claim exactly-once)
- Known limits and repos not included in this release

### 5.6 Patches

1. The fix lands on the default branch first.
2. If `release-X.Y` exists, cherry-pick onto that branch.
3. Only PATCH increments.
4. Update the matrix if OL / SDK also shipped a patch; if they did not, state that the previous GA SDK tag still applies.

### 5.7 Rollback

Write-success collapse, reconciliation red, or a failover storm: stop the roll, return to the previous GA image digest in the matrix, and open an incident record per [32 §10](./32-operations.md). Moving `latest` is not a substitute for a rollback record.

---

## 6. `0.1.0` withdrawal (2026-12-24)

The first `0.1.0` cut did not meet this chapter’s GA bar. GitHub artifacts were withdrawn at the releaser’s request. The next release must follow this chapter’s RC and GA path, using a version number that is free at that time.

| Item | Status |
|---|---|
| open-message / open-ledger GitHub | `v0.1.0` tags and Releases are deleted |
| Hub `0.1.0` tags | Delete was refused: the current Hub credential can push and cannot delete. `jinopen/open-message:0.1.0`, `jinopen/openledgerd:0.1.0`, and `jinopen/openledger-autorecovery:0.1.0` are still present |
| Hub `latest` and git-sha | Still point at the pre-withdrawal digests; not deleted |
| Official OM SDKs | Go / Rust repos are public and were never tagged `v0.1.0` |
| OL Go / Rust clients | Repos are public and were never tagged |
| Java / TypeScript clients | Outside product support scope |
| RC | Tagged `v0.1.0-rc.1` on the six repos plus Hub `0.1.0-rc.1`; `:latest` was not moved. Local RC gate records are in `tmp/ops-records/` |
| Per-repo CI | Every public product repo has `.github/workflows/ci.yml`; default-branch CI is green |
| Install default | `scripts/k8s-install.sh` still defaults to `latest` |

---

## 7. Checklists

### 7.1 Development merge

```text
[ ] Default branch builds
[ ] §3.1 unit commands for that repo are green
[ ] Design or customer docs updated if semantics changed
[ ] Cross-repo impact listed
```

### 7.2 Product GA

```text
[ ] §2.7 release order completed
[ ] §3.2 GA gates passed; records in tmp/ops-records/
[ ] Image digests written into the Release
[ ] Compatibility matrix includes OM / OL / SDK / Meta / protocol ver / delivery promise
[ ] X.Y.Z tags and image tags pushed, without overwriting a previous version
[ ] Install notes give a command pinned to X.Y.Z
[ ] 36 §6 architect/releaser final check completed
```

---

## 8. Related docs

| Doc | Purpose |
|---|---|
| [30](./30-engineering-quality.md) | Implementation qualities and PR checklist |
| [31](../../zh/test/31-test-strategy.md) | OM five test layers and G-API |
| [32](./32-operations.md) | Install, rolling upgrade, compatibility-matrix requirement |
| [33](./33-customer-usage.md) | External promises |
| [36](./36-production-grade-bar.md) | Production-grade bar and releaser final check |
| [27](./27-dual-meta-ops.md) | Coupled-release discipline |
| [21](./21-wire-protocol.md) | Wire protocol version |
| [23](./23-producer-idempotency.md) | Delivery and idempotency stages |
| [install-deploy.md](../../zh/usage/ops/runbooks/install-deploy.md) | Install entry |
| [rolling-upgrade.md](../../zh/usage/ops/runbooks/rolling-upgrade.md) | Rolling upgrade |
