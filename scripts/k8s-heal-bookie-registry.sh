#!/usr/bin/env bash
# Heal bookies that are Ready but missing from the OL Writable registry.
#
# Symptom (gate flake): Pod Ready, AR sidecar reports registry_registered=false
# or writable=false, broker bookieWritable < replicas. Root cause is often a
# dead Oxia client session (`oxia: session no longer exists`) after Oxia recycle
# or long-lived pods — registry refresh fails while the process stays up.
#
# Steps:
# 1. For each Ready bookie pod, read that sidecar's `/api/v1/status`.
# 2. Delete Ready pods whose sidecar is not registered Writable (fresh session).
# 3. After Ready, poll registry up to OM_HEAL_REGISTER_S before deleting again.
# 4. If the same ordinals stay missing across rounds, bounce oxia once then bookies.
# 5. Exit 0 when writable registered count >= expected replicas.
#
# Env:
#   OL_NS                 bookie/Oxia namespace (default open-message)
#   OM_EXPECT             required alive Writable count (default = STS readyReplicas)
#   OM_HEAL_TIMEOUT_S     wait budget seconds (default 240)
#   OM_HEAL_REGISTER_S    post-Ready registry grace seconds (default 45)
#   OM_HEAL_DRY_RUN=1     print missing ids only; do not delete
set -euo pipefail

OL_NS="${OL_NS:-open-message}"
TIMEOUT_S="${OM_HEAL_TIMEOUT_S:-240}"
REGISTER_S="${OM_HEAL_REGISTER_S:-45}"
DRY="${OM_HEAL_DRY_RUN:-0}"

# Read one bookie's AR status via the apiserver pod proxy (no cluster collector).
bookie_ar_status() {
  local pod="$1"
  kubectl get --raw \
    "/api/v1/namespaces/${OL_NS}/pods/${pod}:3183/proxy/api/v1/status" 2>/dev/null || true
}

# Print bookie ids whose local sidecar reports registered + Writable.
cluster_bookie_ids() {
  local pod raw
  for pod in $(ready_bookie_pods); do
    [[ -z "$pod" ]] && continue
    raw="$(bookie_ar_status "$pod")"
    printf '%s' "$raw" | python3 -c '
import sys, json, re
s = sys.stdin.read()
m = re.search(r"\{.*\}", s, re.S)
if not m:
    raise SystemExit
d = json.loads(m.group(0))
registered = d.get("registry_registered")
if registered is None:
    registered = d.get("registryRegistered")
writable = d.get("writable")
bid = d.get("bookie_id") or d.get("bookieId") or ""
if bid and registered and writable:
    print(bid)
' 2>/dev/null || true
  done
}

ready_bookie_pods() {
  kubectl -n "$OL_NS" get pods -l app=bookie \
    --field-selector=status.phase=Running \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null \
    | while read -r name; do
        [[ -z "$name" ]] && continue
        ready="$(kubectl -n "$OL_NS" get pod "$name" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)"
        if [[ "$ready" == "True" ]]; then
          echo "$name"
        fi
      done
}

normalize_list() {
  # stdin lines → stdout unique non-empty
  awk 'NF {print}' | sort -u
}

expect_count() {
  if [[ -n "${OM_EXPECT:-}" ]]; then
    echo "$OM_EXPECT"
    return
  fi
  local n
  n="$(kubectl -n "$OL_NS" get sts bookie -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo 0)"
  echo "${n:-0}"
}

wait_for_registry() {
  local need="$1"
  local budget="$2"
  local end=$((SECONDS + budget))
  local alive_n
  while (( SECONDS < end )); do
    mapfile -t ALIVE < <(cluster_bookie_ids | normalize_list)
    alive_n="${#ALIVE[@]}"
    if [[ "$alive_n" -eq 1 && -z "${ALIVE[0]:-}" ]]; then
      alive_n=0
    fi
    echo "  registry_poll alive=${alive_n} need=${need}"
    if [[ "$alive_n" -ge "$need" ]]; then
      return 0
    fi
    sleep 5
  done
  return 1
}

EXPECT="$(expect_count)"
echo "==> heal bookie registry: expect_alive>=${EXPECT} ns=${OL_NS}"

DEADLINE=$((SECONDS + TIMEOUT_S))
HEAL_ROUNDS=0
OXIA_BOUNCED=0
LAST_MISSING=""

while (( SECONDS < DEADLINE )); do
  mapfile -t READY < <(ready_bookie_pods | normalize_list)
  mapfile -t ALIVE < <(cluster_bookie_ids | normalize_list)
  ALIVE_N="${#ALIVE[@]}"
  READY_N="${#READY[@]}"
  if [[ "$ALIVE_N" -eq 1 && -z "${ALIVE[0]:-}" ]]; then ALIVE=(); ALIVE_N=0; fi
  if [[ "$READY_N" -eq 1 && -z "${READY[0]:-}" ]]; then READY=(); READY_N=0; fi

  echo "ready_pods=${READY_N} alive_registry=${ALIVE_N} expect=${EXPECT}"

  MISSING=()
  for pod in "${READY[@]}"; do
    [[ -z "$pod" ]] && continue
    found=0
    for id in "${ALIVE[@]}"; do
      if [[ "$id" == "$pod" ]]; then
        found=1
        break
      fi
    done
    if [[ "$found" -eq 0 ]]; then
      MISSING+=("$pod")
    fi
  done

  if [[ "$ALIVE_N" -ge "$EXPECT" && "${#MISSING[@]}" -eq 0 ]]; then
    echo "==> heal ok: alive_registry=${ALIVE_N}"
    exit 0
  fi

  if [[ "${#MISSING[@]}" -eq 0 ]]; then
    # After scale-in, STS may still show a terminating ordinal briefly.
    STS_READY="$(kubectl -n "$OL_NS" get sts bookie -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo 0)"
    if [[ "${STS_READY:-0}" -gt "$EXPECT" ]]; then
      echo "  waiting for STS readyReplicas ${STS_READY} -> ${EXPECT}"
      sleep 5
      continue
    fi
    # Sidecar status lag with no orphan Ready pods.
    sleep 5
    continue
  fi

  echo "==> Ready but not in Writable registry: ${MISSING[*]}"
  if [[ "$DRY" == "1" ]]; then
    echo "(dry-run; not deleting)"
    sleep 5
    continue
  fi

  MISSING_KEY="${MISSING[*]}"
  # Same ordinals stuck across rounds → bounce Oxia once so clients can mint new sessions.
  if [[ "$OXIA_BOUNCED" -eq 0 && "$HEAL_ROUNDS" -ge 1 && "$MISSING_KEY" == "$LAST_MISSING" ]]; then
    echo "==> missing unchanged after heal; bounce oxia-0 then bookies"
    OXIA_BOUNCED=1
    kubectl -n "$OL_NS" delete pod oxia-0 --wait=false || true
    kubectl -n "$OL_NS" wait --for=condition=ready pod/oxia-0 --timeout=180s || true
    sleep 3
    kubectl -n "$OL_NS" delete pod -l app=bookie --wait=false || true
    kubectl -n "$OL_NS" rollout status sts/bookie --timeout=300s || true
    wait_for_registry "$EXPECT" 90 || true
    LAST_MISSING=""
    continue
  fi

  HEAL_ROUNDS=$((HEAL_ROUNDS + 1))
  LAST_MISSING="$MISSING_KEY"
  kubectl -n "$OL_NS" delete pod "${MISSING[@]}" --wait=false
  for pod in "${MISSING[@]}"; do
    kubectl -n "$OL_NS" wait --for=condition=ready "pod/${pod}" --timeout=180s >/dev/null 2>&1 || true
  done
  # Registration often trails Ready; give the registry a grace window.
  if wait_for_registry "$EXPECT" "$REGISTER_S"; then
    echo "==> heal ok after register grace: alive_registry>=${EXPECT}"
    exit 0
  fi
done

echo "==> heal timed out: alive_registry may still be < ${EXPECT} (rounds=${HEAL_ROUNDS})" >&2
exit 1
