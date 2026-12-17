# Examples

> Language: [中文](./README-zh.md) | **English**

In-repo **Produce → Consume → Ack** example over OM wire (no external SDK).

## Fastest path (local memory Meta)

```bash
# Terminal 1 — Broker (:6651)
METADATA_BACKEND=memory LISTEN_ADDR=127.0.0.1:6651 ADVERTISE_ADDR=127.0.0.1:6651 \
  RUST_LOG=info cargo run -p broker

# Terminal 2 — Proxy (:6650 entry)
LISTEN_ADDR=0.0.0.0:6650 DEFAULT_BROKER=127.0.0.1:6651 cargo run -p proxy

# Terminal 3 — example (or dial Broker:6651 directly)
OM_SERVICE_URL=127.0.0.1:6650 cargo run -p omexample
```

Expected output includes `customer-acceptance: PASS`.

One-shot script (starts Broker/Proxy in background, tears them down after):

```bash
./scripts/local-example.sh
```

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `OM_SERVICE_URL` / `BROKER` | `127.0.0.1:6650` | Proxy or Broker address |
| `OM_TOPIC` | `public/default/demo` | topic |
| `OM_AUTH_TOKEN` | (empty) | must match Broker `AUTH_TOKEN` |
| `OM_SUBSCRIPTION` | `demo-sub` | subscription name |

## Source

| Path | Notes |
|---|---|
| [`bins/omexample`](../bins/omexample) | Connect → Producer/Send → Subscribe/Flow → Message → Ack |
| Official SDK examples | [Go](https://github.com/devotionalist/open-message-client-go) / [Rust](https://github.com/devotionalist/open-message-client-rust) `examples/produce-consume*` |

Local K8s: `./scripts/k8s-up.sh` then `./scripts/k8s-customer-accept.sh`.
