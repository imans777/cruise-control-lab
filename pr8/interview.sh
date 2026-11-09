#!/usr/bin/env bash
# PR #8 scenario 10 -- what an INTER-broker request knows about a failed disk.
#
#   ./pr8/interview.sh [base|pr|rebased]
#
# PR #8 lives in MonitorUtils#getReplicaPlacementInfo, which only runs when the
# cluster model is built with disk information. An inter-broker request builds the
# model WITHOUT it -- Broker.java then sets `_diskByLogdir = emptySortedMap()`, so the
# broker has no disks at all, describeLogDirs is never called, and nothing can know a
# log dir failed. The question this answers is not "did the PR break inter-broker"
# (it cannot reach that code) but "is Cruise Control accurate there", and what the PR
# does to the answer.
#
# Dry runs only. Needs a failed disk; it fails b3/d1 itself if nothing is failed.
. "$(dirname "$0")/../lib.sh"
need_docker
require_profile_built

SIDE="${1:-rebased}"
RUNS="$LAB/pr8/runs"
mkdir -p "$RUNS"

"$LAB/faildisk.sh" status | grep -q "nothing failed" && "$LAB/faildisk.sh" 3 d1
"$LAB/pr8/cc.sh" "$SIDE" default
wait_model_ready "${MIN_PARTITIONS:-23}" || exit 1

cap() {  # cap <label> <query> -- broker DISK capacity as this request sees it
  local label="$1" q="$2"
  curl -sS -m 60 "$CC/$q" -o "$RUNS/inter-$SIDE-$label.json" -w '' 2>/dev/null
  python3 - "$RUNS/inter-$SIDE-$label.json" "$label" <<'PY'
import json, sys
try:
    d = json.load(open(sys.argv[1]))
except Exception as e:
    print(f"    {sys.argv[2]:<28} could not parse: {e}"); sys.exit(0)
rows = d.get("brokers") or []
out = []
for b in sorted(rows, key=lambda x: x.get("Broker", -1)):
    out.append(f"b{b['Broker']} cap {b['DiskCapacityMB']:.0f} used {b['DiskMB']:.0f} ({b['DiskPct']:.2f}%)")
print(f"    {sys.argv[2]:<28} " + "   ".join(out))
PY
}

hr; echo "the SAME broker, the SAME second, two ways of asking -- build '$SIDE'"; hr
cap with-disk-info "load?populate_disk_info=true&json=true"
cap without-disk-info "load?json=true"

hr; echo "the load table of an INTER-broker rebalance (default goals, hard goals on)"; hr
"$LAB/ask.sh" -o "$RUNS/inter-$SIDE-rebalance.txt" "rebalance?dryrun=true&verbose=true" \
  > "$RUNS/inter-$SIDE-rebalance.full" 2>&1 || true
head -1 "$RUNS/inter-$SIDE-rebalance.full"
grep -m1 "Optimization has" "$RUNS/inter-$SIDE-rebalance.txt" | sed 's/^/    /' || \
  { echo "    no plan -- the request was rejected:"; fold -w 140 "$RUNS/inter-$SIDE-rebalance.txt" | head -6 | sed 's/^/      /'; }
echo "    DISK_CAP / DISK as the inter-broker model sees each broker:"
{ grep -E "^localhost," "$RUNS/inter-$SIDE-rebalance.txt" || true; } | tail -3 \
  | awk -F, '{gsub(/ /,"",$2); gsub(/ /,"",$4); gsub(/ /,"",$5); printf "      broker %s   DISK_CAP %s   DISK %s\n", $2, $4, $5}'
echo "    any log-dir rows at all? (a disk-info model would print them)"
echo "      $(grep -c '/var/lib/kafka/d' "$RUNS/inter-$SIDE-rebalance.txt" || true) lines mentioning a log dir"
echo "    goal statuses:"
{ grep -oE "Stats for [A-Za-z]+\((FIXED|NO-ACTION|VIOLATED)\)" "$RUNS/inter-$SIDE-rebalance.txt" || true; } \
  | sed 's/Stats for /      /' | head -12

hr; echo "the same, with the failed disk's offline replicas excluded from movement"; hr
"$LAB/ask.sh" -o "$RUNS/inter-$SIDE-rebalance-nobig.txt" "rebalance?dryrun=true&verbose=true&excluded_topics=big" \
  > "$RUNS/inter-$SIDE-rebalance-nobig.full" 2>&1 || true
head -1 "$RUNS/inter-$SIDE-rebalance-nobig.full"
grep -m1 "Optimization has" "$RUNS/inter-$SIDE-rebalance-nobig.txt" | sed 's/^/    /' || \
  { echo "    no plan -- rejected:"; fold -w 140 "$RUNS/inter-$SIDE-rebalance-nobig.txt" | head -5 | sed 's/^/      /'; }
echo "    DISK_CAP / DISK as the inter-broker model sees each broker:"
{ grep -E "^localhost," "$RUNS/inter-$SIDE-rebalance-nobig.txt" || true; } | tail -3 \
  | awk -F, '{gsub(/ /,"",$2); gsub(/ /,"",$4); gsub(/ /,"",$5); printf "      broker %s   DISK_CAP %s   DISK %s\n", $2, $4, $5}'
echo "    log-dir rows: $(grep -c '/var/lib/kafka/d' "$RUNS/inter-$SIDE-rebalance-nobig.txt" || true)"

hr; echo "a plan whose ONLY destination is the broker with the failed disk"; hr
"$LAB/ask.sh" -G -o "$RUNS/inter-$SIDE-proposals-dest3.txt" \
  "proposals?destination_broker_ids=3&verbose=true" > "$RUNS/inter-$SIDE-proposals-dest3.full" 2>&1 || true
head -1 "$RUNS/inter-$SIDE-proposals-dest3.full"
grep -m1 "Optimization has" "$RUNS/inter-$SIDE-proposals-dest3.txt" | sed 's/^/    /' || true
echo "    proposal lines: $(grep -cE '^\{(hot|big|idle|__)' "$RUNS/inter-$SIDE-proposals-dest3.txt" 2>/dev/null || true)"

hr; echo "what the inter-broker DiskCapacityGoal believes it may fill broker 3 to:"
python3 - <<'PY'
thr = 0.8
for name, cap in (("inter-broker model (capacity config, dead disk included)", 40000.0),
                  ("disk-info model on this PR (alive disks only)", 30000.0)):
    print(f"    {name:<58} {cap:8.0f} x {thr} = {cap * thr:8.0f} MB")
print(f"    {'difference -- space the inter-broker path believes in':<58} {(40000 - 30000) * thr:8.0f} MB")
PY
hr
