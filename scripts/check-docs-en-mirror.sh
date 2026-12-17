#!/usr/bin/env bash
# List Chinese docs under docs/ that lack an English twin under docs/en/
# (skips docs/en itself). Exit 1 if any are missing.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
missing=0
while IFS= read -r -d '' f; do
  rel="${f#"$root/docs/"}"
  case "$rel" in
    en/*) continue ;;
    # Process artifacts stay local (see .gitignore / docs/README.md)
    zh/usage/ops/records/*|en/usage/ops/records/*) continue ;;
  esac
  en="$root/docs/en/$rel"
  if [[ ! -f "$en" ]]; then
    echo "MISSING EN: docs/en/$rel"
    missing=$((missing + 1))
  fi
done < <(find "$root/docs" -type f -name '*.md' -print0 | sort -z)
if [[ "$missing" -gt 0 ]]; then
  echo "Missing $missing English mirror(s)."
  exit 1
fi
echo "OK: all Chinese docs have docs/en/ twins."
