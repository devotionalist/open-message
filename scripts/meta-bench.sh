#!/usr/bin/env bash
# Placeholder bench harness — metabench binary retired with Go; use cargo bench / external load.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
echo "meta-bench: use cargo test / k8s-customer-accept; dedicated metabench not ported yet."
echo "ROOT=$ROOT"
exit 0