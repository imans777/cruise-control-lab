#!/usr/bin/env bash
# Phase A integration scenarios on experiment-all (dry runs only, nothing executes).
#
#   ./experiment-all/sA.sh        the list
#   ./experiment-all/sA.sh a|b    run one (output: experiment-all/runs/sA-<x>-<sha>/)
#
#   a  16->1, 1->3, 16->3: a rebalance_disk scoped to broker 2 with the I/O goal in intra.broker.goals touches
#      only broker 2; both summary lines name the scope and count only its 4 disks; the JSON has ioRate; the I/O
#      goal's stats are disk-level only. Then the same request unscoped, for comparison.
#   b  16->7: intra.broker.disk.io.balance.threshold unset follows intra.broker.disk.balance.threshold: the I/O
#      unbalanced-disk count at intra=1.05 vs intra=3.0 (disk.balance.threshold pinned at 1.3).
. "$(dirname "$0")/../lib.sh"
EA=$BUILDS_DIR/cc-ea-lab
SHA=$(git -C "$EA" rev-parse --short=8 HEAD)
EAD=$LAB/experiment-all

start_ea() {   # <name> <extra overlay lines...>
  local name="$1"; shift
  local ov="$EAD/runs/overlay-sA-$name.properties" out="$EAD/runs/cc-sA-$name-$SHA-$(date +%H%M%S).out"
  cp "$LAB/pr16/overlays/overlay-pr.properties" "$ov"
  echo "max.active.user.tasks=30" >> "$ov"   # the readiness gate's dry runs must not exhaust the default 5
  for line in "$@"; do echo "$line" >> "$ov"; done
  ensure_build "$EA"
  pkill -f KafkaCruiseControlMain || true; sleep 3
  REPO="$EA" OVERLAY="$ov" python3 "$LAB/detach.py" "$out" "$LAB/start-cc.sh"
  for _ in $(seq 1 60); do sleep 3; curl -sS -m 5 -o /dev/null "$CC/state?substates=executor" 2>/dev/null && break; done
  wait_model_ready
  # The model can still answer NotEnoughValidWindows right after a start: gate on one dry run answering 200.
  for _ in $(seq 1 20); do "$LAB/ask.sh" -j -o /dev/null "rebalance?rebalance_disk=true&dryrun=true" >/dev/null 2>&1 && break; sleep 10; done
  echo "  experiment-all $SHA on :9090, overlay $ov"
}

ask_both() {   # <dir> <label> <query>: JSON and plaintext of one dry run
  "$LAB/ask.sh" -j -o "$1/$2.json" "$3&verbose=true" > /dev/null
  "$LAB/ask.sh" -o "$1/$2.txt" "$3&verbose=true" > /dev/null
}

case "${1:-}" in
  a)
    D="$EAD/runs/sA-a-$SHA"; mkdir -p "$D"
    start_ea a
    ask_both "$D" scoped "rebalance?rebalance_disk=true&dryrun=true&destination_broker_ids=2"
    ask_both "$D" full "rebalance?rebalance_disk=true&dryrun=true"
    "$0" a-check
    ;;
  a-check)
    D="$EAD/runs/sA-a-$SHA"
    python3 - "$D" <<'PY'
import json, re, sys
d = sys.argv[1]
ok = fail = 0
def check(cond, what, detail=""):
    global ok, fail
    print(f"  {'PASS' if cond else 'FAIL'}  {what}  {detail}")
    ok += cond; fail += not cond
def find(o, key):
    if isinstance(o, dict):
        if key in o: yield o[key]
        for v in o.values(): yield from find(v, key)
    elif isinstance(o, list):
        for v in o: yield from find(v, key)
for label, scoped in (("scoped", True), ("full", False)):
    j = json.load(open(f"{d}/{label}.json")); t = open(f"{d}/{label}.txt").read()
    print(f"-- {label}: rebalance_disk=true{'&destination_broker_ids=2' if scoped else ''}")
    brokers = set()
    for p in j.get("proposals", []):
        old, new = p.get("oldReplicaLogdirs", {}), p.get("newReplicaLogdirs", {})
        brokers |= {b for b in set(old) | set(new) if old.get(b) != new.get(b)}
    statuses = {g["goal"]: g["status"] for g in j.get("goalSummary", [])}
    print(f"     goals: {statuses}")
    print(f"     brokers whose disks the plan changes: {sorted(brokers)}")
    if scoped:
        check(bool(brokers) and brokers <= {"2"}, "16->1 + #1: only broker 2's disks change (I/O goal in intra.broker.goals)")
    before = next(find(j, "diskStatisticsBefore"), None)
    check(before is not None and "ioRate" in before, "16->3: diskStatisticsBefore has ioRate")
    if before:
        print(f"     diskStatisticsBefore: numAliveDisks {before['numAliveDisks']}, usage unbalanced "
              f"{before['usage']['numUnbalancedDisks']}, ioRate unbalanced {before['ioRate']['numUnbalancedDisks']}, "
              f"maxRatio {before['ioRate']['maxRatio']}")
        check(before["numAliveDisks"] == (4 if scoped else 12), "1->3: the stats count the disks of the scope only",
              f"numAliveDisks={before['numAliveDisks']}")
    lines = [l for l in t.splitlines() if l.startswith("Disk usage balance") or l.startswith("Disk I/O balance")]
    for l in lines: print(f"     | {l}")
    tag = " of brokers [2]" if scoped else ""
    check(any(l.startswith(f"Disk usage balance{tag} (before") for l in lines), f"summary: 'Disk usage balance{tag}'")
    check(any(l.startswith(f"Disk I/O balance{tag} (before") for l in lines), f"summary: 'Disk I/O balance{tag}' (I/O goal ran)")
    m = re.search(r"Stats for IntraBrokerDiskIORateDistributionGoal\(\w+\):\n(.*?)\n\n", t, re.S)
    check(m is not None and "DISK IO RATE:{" in m.group(1) and "AVG:{cpu" not in m.group(1),
          "16->3: the I/O goal's stats are disk-level only, with the DISK IO RATE block")
print(f"\n  {ok} passed, {fail} failed")
PY
    ;;
  b)
    D="$EAD/runs/sA-b-$SHA"; mkdir -p "$D"
    for intra in 1.05 3.0; do
      start_ea "b-$intra" "disk.balance.threshold=1.3" "intra.broker.disk.balance.threshold=$intra"
      "$LAB/ask.sh" -j -o "$D/intra-$intra.json" "rebalance?rebalance_disk=true&dryrun=true" > /dev/null
    done
    python3 - "$D" <<'PY'
import json, sys
d = sys.argv[1]
def before(f):
    j = json.load(open(f))
    def find(o):
        if isinstance(o, dict):
            if "diskStatisticsBefore" in o: return o["diskStatisticsBefore"]
            for v in o.values():
                r = find(v)
                if r: return r
    return find(j)
s, l = before(f"{d}/intra-1.05.json"), before(f"{d}/intra-3.0.json")
print(f"  intra.broker.disk.balance.threshold=1.05 (io unset): ioRate unbalanced {s['ioRate']['numUnbalancedDisks']} of {s['numAliveDisks']}, usage unbalanced {s['usage']['numUnbalancedDisks']}")
print(f"  intra.broker.disk.balance.threshold=3.0  (io unset): ioRate unbalanced {l['ioRate']['numUnbalancedDisks']} of {l['numAliveDisks']}, usage unbalanced {l['usage']['numUnbalancedDisks']}")
cond = s['ioRate']['numUnbalancedDisks'] > l['ioRate']['numUnbalancedDisks']
print(f"  {'PASS' if cond else 'FAIL'}  16->7: with disk.balance.threshold pinned at 1.3, the I/O band moves with intra.broker.disk.balance.threshold")
PY
    ;;
  *) sed -n 2,11p "$0" ;;
esac
