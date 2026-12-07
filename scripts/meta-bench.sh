#!/usr/bin/env bash
# Meta/produce stress entry — prefer k8s-stress against a live cluster.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
exec "$ROOT/scripts/k8s-stress.sh" "$@"
