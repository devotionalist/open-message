# Build from parent of open-message (path dep open-ledger-client-rust):
#   docker build -f open-message/Dockerfile -t open-message:local .
# Client: https://github.com/devotionalist/open-ledger-client-rust
FROM rust:1.99-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /w
COPY open-ledger-client-rust ./open-ledger-client-rust
COPY open-message ./open-message
WORKDIR /w/open-message
RUN cargo build --release -p broker -p proxy -p faultdrill -p omctl -p omexample -p omstress

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /w/open-message/target/release/broker /usr/local/bin/broker
COPY --from=builder /w/open-message/target/release/proxy /usr/local/bin/proxy
COPY --from=builder /w/open-message/target/release/faultdrill /usr/local/bin/faultdrill
COPY --from=builder /w/open-message/target/release/omctl /usr/local/bin/omctl
COPY --from=builder /w/open-message/target/release/omexample /usr/local/bin/omexample
COPY --from=builder /w/open-message/target/release/omstress /usr/local/bin/omstress
ENV RUST_LOG=info
ENTRYPOINT ["/usr/local/bin/broker"]
