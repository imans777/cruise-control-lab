#!/usr/bin/env bash
# D6 on experiment-all (Integration PR#26 -> PR#1): intra-broker self-healing rebalances only the brokers whose disks
# the detection goal moved replicas between ("Brokers to heal: [..]"). pr26's own scenario 8 stacks all three brokers,
# so there it heals [1, 2, 3] and cannot show the narrowing. EXECUTES twice, on the tip copy $BUILDS_DIR/cc-ea-lab
# (EA_PRE35=<copy> for another one; while PR #35 was in the branch this ran on the copy before it, as #35 refuses every
# move on this JBOD lab), through pr26's cells (cc.sh detect / selfheal):
#
#   ./experiment-all/sD6.sh        run it (~20 min); output also in experiment-all/runs/sD6-<sha>.log
#   SKIP_PREP=1 ./experiment-all/sD6.sh   keep the current layout (broker 3 already evened out), from the precondition on
#
#   prep  pr26's START layout (every broker stacked on d1), then on the detect cell (no self-healing) a rebalance_disk
#         scoped to broker 3 (#1) evens out broker 3 only; an unscoped disk dry run must then plan log-dir moves on
#         brokers 1 and 2 only -- the precondition
#   1     the selfheal cell's detector reports "Brokers to heal: [1, 2]"
#   2     the healing execution moves log dirs on brokers 1 and 2, and none on broker 3
EA=${EA_PRE35:-$BUILDS_DIR/cc-ea-lab}
export EA_REPO="$EA" EA_REPLACES="$BUILDS_DIR/cc-pr26"
. "$(dirname "$0")/../lib.sh"
PRN=26; . "$LAB/prkit.sh"
SHA=$(git -C "$EA" rev-parse --short=8 HEAD)
OD="$LAB/experiment-all/runs/sD6-$SHA"; mkdir -p "$OD"
OUT="$LAB/experiment-all/runs/sD6-$SHA.log"

placement() {  # <file>: "broker partition logdir" for every non-future replica
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 | python3 -c '
import json, sys
for b in json.load(sys.stdin)["brokers"]:
    for d in b["logDirs"]:
        for p in d.get("partitions", []):
            if not p.get("isFuture"):
                print(b["broker"], p["partition"], d["logDir"])' | sort > "$1"
}
changed_brokers() {  # <before> <after>: broker -> number of replicas whose log dir changed
  python3 - "$1" "$2" <<'PY'
import sys, collections
def load(f): return {(b, p): d for b, p, d in (l.split() for l in open(f))}
a, b = load(sys.argv[1]), load(sys.argv[2])
c = collections.Counter(k[0] for k in a if k in b and a[k] != b[k])
print(" ".join(f"b{k}={c[k]}" for k in sorted(c)) or "none")
PY
}
plan_brokers() {  # <json>: the brokers whose log dirs a rebalance_disk response changes
  python3 -c '
import json, sys
j = json.load(open(sys.argv[1])); s = set()
for p in j.get("proposals", []):
    o, n = p.get("oldReplicaLogdirs", {}), p.get("newReplicaLogdirs", {})
    s |= {b for b in set(o) | set(n) if o.get(b) != n.get(b)}
print(" ".join(sorted(s)) or "none")' "$1"
}
verdict() { if eval "$2"; then echo "  PASS  $1"; else echo "  FAIL  $1"; fi; }

{
  hr; echo "D6 on experiment-all $SHA ($(basename "$EA"))"; hr
  if [ -z "${SKIP_PREP:-}" ]; then
    ./throttle.sh 4 > /dev/null   # no log-dir throttle for the prep moves (the selfheal cell brings its own 5 MB/s)
    ./pr26/run.sh reset
  fi
  [ "$(cat "$LAB/pr26/.running-variant" 2>/dev/null | cut -f2)" = detect ] || ./pr26/cc.sh detect 2>&1 | { grep -E 'answering|FATAL' || true; } | sed 's/^/  /'
  warm
  ./modelcheck.sh -q || echo "  WARNING: the model disagrees with the cluster (./modelcheck.sh)"
  if [ -z "${SKIP_PREP:-}" ]; then
    echo "  prep: rebalance_disk scoped to broker 3, executed on the detect cell (self-healing off)"
    code=$(fetch "$OD/prep-dry.json" "rebalance?rebalance_disk=true&dryrun=true&destination_broker_ids=3&verbose=true&json=true")
    echo "    dry run HTTP $code, brokers it changes: $(plan_brokers "$OD/prep-dry.json")"
    res=$(execute_once "$OD/prep-exec.json" "rebalance?rebalance_disk=true&dryrun=false&destination_broker_ids=3")
    echo "    POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
    sleep 5; echo "    executor idle after $(wait_idle 900)s"
    sleep 20
  fi
  code=$(fetch "$OD/pre.json" "rebalance?rebalance_disk=true&dryrun=true&verbose=true&json=true")
  pre=$(plan_brokers "$OD/pre.json")
  echo "  precondition: unscoped disk dry run (HTTP $code) changes brokers: $pre"
  verdict "prep  the detection's plan touches brokers 1 and 2 only" "[ '$pre' = '1 2' ]"

  placement "$OD/before.txt"
  loff=$(log_offset)
  SIDE=pr ./pr26/cc.sh selfheal 2>&1 | { grep -E 'answering|FATAL' || true; } | sed 's/^/  /'
  echo "  waiting for the detector (up to 15 min: the usage goal needs valid windows after a restart)"
  t0=$(date +%s); line=""
  while [ $(( $(date +%s) - t0 )) -lt 900 ]; do
    line=$(log_since "$loff" | grep 'INTRA_BROKER_GOAL_VIOLATION detected' | tail -1 || true)
    [ -n "$line" ] && break
    sleep 10
  done
  echo "$line" | { grep -o 'Brokers to heal: \[[0-9, ]*\]' || echo "no detection"; } | sed "s/^/    after $(( $(date +%s) - t0 ))s: /"
  verdict "1  the detector reports Brokers to heal: [1, 2]" "echo '$line' | grep -q 'Brokers to heal: \[1, 2\]'"

  echo "  waiting for the healing execution to start and finish"
  for _ in $(seq 1 120); do [ "$(exec_state)" != NO_TASK_IN_PROGRESS ] && break; sleep 5; done
  echo "    executor idle after $(wait_idle 1800)s"
  log_since "$loff" | { grep -E 'Starting [0-9]+ intra-broker partition movements|Execution (succeeded|stopped|failed)' || true; } | short | cut -c1-200 | sed 's/^/    /'
  sleep 10
  placement "$OD/after.txt"
  moved=$(changed_brokers "$OD/before.txt" "$OD/after.txt")
  echo "  replicas whose log dir the healing changed, per broker: $moved"
  verdict "2a the healing moved log dirs on broker 1 and 2" "echo '$moved' | grep -q 'b1=' && echo '$moved' | grep -q 'b2='"
  verdict "2b and none on broker 3" "! echo '$moved' | grep -q 'b3='"
  log_since "$loff" | { grep -E 'Self healing|self-healing|INTRA_BROKER_GOAL_VIOLATION' || true; } | short | cut -c1-260 | sed 's/^/    /' | tail -6
  ./throttle.sh 2>/dev/null | sed -n '/^  broker/p' | sed 's/^/  log-dir throttle after: /'
} 2>&1 | tee "$OUT"
