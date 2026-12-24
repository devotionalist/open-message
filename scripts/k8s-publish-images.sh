#!/usr/bin/env bash
# Build the open-message **release** runtime image in the Colima VM, tag Hub repos, and push.
# Packs cargo --release bins only (never target/debug). Reuses cargo / apt caches.
# Does not prune images or volumes.
set -euo pipefail
export PATH="${HOME}/.local/bin:/usr/local/bin:/opt/homebrew/bin:${PATH}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PARENT="$(cd "$ROOT/.." && pwd)"
HUB_USER="${OM_HUB_USER:-jinopen}"
OM_TAG="${OM_IMAGE_TAG:-$(git -C "$ROOT" rev-parse --short HEAD)}"
OL_TAG="${OL_IMAGE_TAG:-$(git -C "$PARENT/open-ledger" rev-parse --short HEAD)}"
PUSH="${OM_PUSH:-1}"
# RC tags are candidates and must not move Hub :latest (design 42 §5.2 / §5.4).
PUSH_LATEST="${OM_PUSH_LATEST:-1}"
if [[ "$OM_TAG" == *-rc.* || "$OL_TAG" == *-rc.* ]]; then
  PUSH_LATEST=0
fi

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing command: $1" >&2
    exit 1
  }
}
need docker
need git

if [[ ! -d "$PARENT/open-ledger-client-rust" ]]; then
  echo "missing sibling $PARENT/open-ledger-client-rust" >&2
  exit 1
fi
if [[ ! -d "$PARENT/open-ledger" ]]; then
  echo "missing sibling $PARENT/open-ledger" >&2
  exit 1
fi

echo "==> compile Linux --release bins (om-cargo-* caches)"
docker run --rm \
  -v "$PARENT":/w \
  -v om-cargo-reg:/usr/local/cargo/registry \
  -v om-cargo-git:/usr/local/cargo/git \
  -v om-cargo-target:/cargo-target \
  -v ol-apt-cache:/var/cache/apt \
  -e CARGO_TARGET_DIR=/cargo-target \
  -w /w/open-message \
  rust:1.99-bookworm \
  bash -c 'set -euo pipefail
    apt-get update -qq
    apt-get install -y -qq protobuf-compiler
    cargo build --release -p broker -p proxy -p faultdrill -p omctl -p omexample -p omstress
    strip /cargo-target/release/broker /cargo-target/release/proxy \
      /cargo-target/release/faultdrill /cargo-target/release/omctl \
      /cargo-target/release/omexample /cargo-target/release/omstress
  '

# Colima Docker sees the workspace mount; macOS /tmp is not a reliable build context.
mkdir -p "$ROOT/tmp"
CTX="$(mktemp -d "$ROOT/tmp/om-hub-image-XXXXXX")"
cleanup() { rm -rf "$CTX"; }
trap cleanup EXIT
echo "==> copy release bins out of om-cargo-target"
docker run --rm \
  -v om-cargo-target:/cargo-target \
  -v "$CTX":/out \
  debian:bookworm-slim \
  bash -c 'set -euo pipefail
    for b in broker proxy faultdrill omctl omexample omstress; do
      src="/cargo-target/release/$b"
      test -x "$src"
      # Refuse debug artifacts even if a leftover debug binary is newer.
      case "$src" in
        */release/*) ;;
        *) echo "refusing non-release binary $src" >&2; exit 1 ;;
      esac
      cp "$src" "/out/$b"
    done
  '
cat >"$CTX/Dockerfile" <<'EOF'
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY broker proxy faultdrill omctl omexample omstress /usr/local/bin/
ENV RUST_LOG=info
ENTRYPOINT ["/usr/local/bin/broker"]
EOF

echo "==> pack open-message runtime image"
docker build -t open-message:local -t "${HUB_USER}/open-message:${OM_TAG}" -t "${HUB_USER}/open-message:latest" "$CTX"

echo "==> compile open-ledger --release bins (ol-cargo-* caches)"
docker run --rm \
  -v "$PARENT/open-ledger":/src \
  -v ol-cargo-reg:/usr/local/cargo/registry \
  -v ol-cargo-git:/usr/local/cargo/git \
  -v om-ol-cargo-target:/cargo-target \
  -v ol-apt-cache:/var/cache/apt \
  -e CARGO_TARGET_DIR=/cargo-target \
  -w /src \
  rust:1.99-bookworm \
  bash -c 'set -euo pipefail
    apt-get update -qq
    apt-get install -y -qq protobuf-compiler clang libclang-dev
    cargo build --release -p openledgerd -p openledger-autorecovery
    strip /cargo-target/release/openledgerd /cargo-target/release/openledger-autorecovery
  '

OLCTX="$(mktemp -d "$ROOT/tmp/ol-hub-image-XXXXXX")"
cleanup_ol() { rm -rf "$CTX" "$OLCTX"; }
trap cleanup_ol EXIT
docker run --rm \
  -v om-ol-cargo-target:/cargo-target \
  -v "$OLCTX":/out \
  debian:bookworm-slim \
  bash -c 'set -euo pipefail
    test -x /cargo-target/release/openledgerd
    test -x /cargo-target/release/openledger-autorecovery
    cp /cargo-target/release/openledgerd /out/openledgerd
    cp /cargo-target/release/openledger-autorecovery /out/openledger-autorecovery
  '
cat >"$OLCTX/Dockerfile.openledgerd" <<'EOF'
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY openledgerd /usr/local/bin/openledgerd
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/openledgerd"]
EOF
cat >"$OLCTX/Dockerfile.autorecovery" <<'EOF'
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY openledger-autorecovery /usr/local/bin/openledger-autorecovery
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/openledger-autorecovery"]
EOF
docker build -f "$OLCTX/Dockerfile.openledgerd" -t openledgerd:local -t "${HUB_USER}/openledgerd:${OL_TAG}" -t "${HUB_USER}/openledgerd:latest" "$OLCTX"
docker build -f "$OLCTX/Dockerfile.autorecovery" -t openledger-autorecovery:local -t "${HUB_USER}/openledger-autorecovery:${OL_TAG}" -t "${HUB_USER}/openledger-autorecovery:latest" "$OLCTX"

if [[ "$PUSH" == "1" ]]; then
  echo "==> push Hub images as ${HUB_USER}"
  docker push "${HUB_USER}/open-message:${OM_TAG}"
  docker push "${HUB_USER}/openledgerd:${OL_TAG}"
  docker push "${HUB_USER}/openledger-autorecovery:${OL_TAG}"
  if [[ "$PUSH_LATEST" == "1" ]]; then
    docker push "${HUB_USER}/open-message:latest"
    docker push "${HUB_USER}/openledgerd:latest"
    docker push "${HUB_USER}/openledger-autorecovery:latest"
  else
    echo "==> skip Hub :latest (RC or OM_PUSH_LATEST=0)"
  fi
fi

echo "published:"
if [[ "$PUSH_LATEST" == "1" ]]; then
  echo "  ${HUB_USER}/open-message:${OM_TAG}  (+ latest)"
  echo "  ${HUB_USER}/openledgerd:${OL_TAG}  (+ latest)"
  echo "  ${HUB_USER}/openledger-autorecovery:${OL_TAG}  (+ latest)"
else
  echo "  ${HUB_USER}/open-message:${OM_TAG}"
  echo "  ${HUB_USER}/openledgerd:${OL_TAG}"
  echo "  ${HUB_USER}/openledger-autorecovery:${OL_TAG}"
fi
echo "  oxia/oxia:latest  (public upstream)"
