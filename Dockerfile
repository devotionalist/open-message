# Build from parent of open-message (path dep open-ledger-client-rust):
#   docker build -f open-message/Dockerfile -t open-message:local .
# Client: https://github.com/devotionalist/open-ledger-client-rust
FROM node:22-bookworm AS spa
WORKDIR /spa
COPY open-message/web/console/package.json open-message/web/console/package-lock.json ./
RUN npm ci
COPY open-message/web/console/ ./
RUN npm run build

FROM rust:1.99-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /w
# open-ledger-client path-depends on open-ledger-wire at ../open-ledger/crates/open-ledger-wire
COPY open-ledger/crates/open-ledger-wire ./open-ledger/crates/open-ledger-wire
COPY open-ledger-client-rust ./open-ledger-client-rust
COPY open-message ./open-message
WORKDIR /w/open-message
RUN cargo build --release -p broker -p proxy -p console -p faultdrill -p omexample -p omstress

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /w/open-message/target/release/broker /usr/local/bin/broker
COPY --from=builder /w/open-message/target/release/proxy /usr/local/bin/proxy
COPY --from=builder /w/open-message/target/release/om-console /usr/local/bin/om-console
COPY --from=builder /w/open-message/target/release/faultdrill /usr/local/bin/faultdrill
COPY --from=builder /w/open-message/target/release/omexample /usr/local/bin/omexample
COPY --from=builder /w/open-message/target/release/omstress /usr/local/bin/omstress
COPY --from=spa /spa/dist /usr/share/om-console/dist
ENV RUST_LOG=info
ENV OM_CONSOLE_STATIC=/usr/share/om-console/dist
ENTRYPOINT ["/usr/local/bin/broker"]
