#!/usr/bin/env bash
# Runs every Maelstrom workload this repository makes claims about, one at a
# time, and writes each run's evidence to results/<name>/ (Maelstrom's own
# store directory: results.edn, history.edn, history.txt, messages.svg,
# timeline.html) plus a one-line verdict in results/summary.txt.
#
# Exits non-zero if any workload the repo claims is not valid.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
MAELSTROM=${MAELSTROM:-$ROOT/.maelstrom/maelstrom}
BIN=${BIN:-$ROOT/bin}
OUT=${OUT:-$ROOT/results}
LIMIT=${LIMIT:-10}

mkdir -p "$OUT"
: > "$OUT/summary.txt"
failed=0

run() {
  local name=$1; shift
  printf '%-22s ' "$name"
  ( cd "$OUT" && "$MAELSTROM" test "$@" ) > "$OUT/$name.log" 2>&1
  local store
  store=$(readlink -f "$OUT/store/latest")
  if [ -f "$store/results.edn" ]; then
    rm -rf "$OUT/$name"
    mkdir -p "$OUT/$name"
    cp -r "$store"/. "$OUT/$name"/ 2>/dev/null
    local verdict
    verdict=$(sed -n '/:workload {/,$p' "$OUT/$name/results.edn" | grep -o ':valid? [a-z:]*' | head -1)
    local avail
    avail=$(grep -o ':ok-fraction [0-9.]*' "$OUT/$name/results.edn" | head -1)
    local msgs
    msgs=$(grep -o ':msgs-per-op [0-9.]*' "$OUT/$name/results.edn" | tail -1)
    local status="FAIL"
    case "$verdict" in
      *true*) status="PASS" ;;
      *) failed=1 ;;
    esac
    echo "$status  :workload {$verdict}  $avail  $msgs" | tee -a "$OUT/summary.txt"
  else
    echo "NO RESULTS (see $OUT/$name.log)" | tee -a "$OUT/summary.txt"
    failed=1
  fi
}

run echo        -w echo            --bin "$BIN/echo"      --node-count 1 --time-limit "$LIMIT"
run unique-ids  -w unique-ids      --bin "$BIN/uniqid"    --node-count 3 --time-limit "$LIMIT" --rate 500 --availability total --nemesis partition
run broadcast-3a -w broadcast      --bin "$BIN/broadcast" --node-count 1 --time-limit "$LIMIT" --rate 10
run broadcast-3b -w broadcast      --bin "$BIN/broadcast" --node-count 5 --time-limit "$LIMIT" --rate 10
run broadcast-3c -w broadcast      --bin "$BIN/broadcast" --node-count 5 --time-limit "$LIMIT" --rate 10 --nemesis partition
run broadcast-3d -w broadcast      --bin "$BIN/broadcast" --node-count 5 --time-limit "$LIMIT" --rate 10 --topology grid --nemesis partition
run g-counter   -w g-counter       --bin "$BIN/gcounter"  --node-count 3 --time-limit "$LIMIT" --rate 100 --nemesis partition
run kafka       -w kafka           --bin "$BIN/kafka"     --node-count 1 --concurrency 2 --rate 50 --time-limit "$LIMIT"
run txn         -w txn-rw-register --bin "$BIN/txnkv"     --node-count 3 --concurrency 2n --time-limit "$LIMIT" --rate 50 --consistency-models read-uncommitted --availability total --nemesis partition
run riftlog     -w kafka           --bin "$BIN/riftlog" --node-count 3 --concurrency 2n --rate 20 --time-limit "$LIMIT" --nemesis partition

exit $failed
