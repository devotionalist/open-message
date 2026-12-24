# Contributing

Product-wide development, test, and release rules for open-message, open-ledger, and the related client libraries:

- Chinese (authority for process gates): [docs/zh/develop/design/42-dev-test-release.md](./docs/zh/develop/design/42-dev-test-release.md)
- English: [docs/en/develop/design/42-dev-test-release.md](./docs/en/develop/design/42-dev-test-release.md)

Design conclusions belong in `docs/zh/develop/design/*`. Chat is not authoritative.

Default-branch CI for this repo is `.github/workflows/ci.yml`. The other public product repos (`open-ledger`, the Go / Rust SDKs, and the Go / Rust OL clients) each have the same workflow name. Java / TypeScript clients are out of support scope. Cluster images are built with `scripts/k8s-publish-images.sh`.
