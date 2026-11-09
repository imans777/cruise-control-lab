#!/usr/bin/env bash
# PR #7 -- "Add intra.broker.disk.balance.threshold config for intra-broker disk goals"
#   https://github.com/imans777/cruise-control/pull/7
#
#   ./pr7/run.sh        list the scenarios
#   ./pr7/run.sh N      run scenario N
#   ./pr7/run.sh reset  PR build on :9090 at the lab defaults, load generators back
#
# Every scenario is a dry run. The PR changes a threshold the ANALYZER reads, so
# the proposal is the whole story and nothing here needs to execute -- the disk
# layout you started with is the one you end with.
. "$(dirname "$0")/../lib.sh"
need_docker
require_profile_built

RUNS="$LAB/pr7/runs"
mkdir -p "$RUNS"
MINP="${MIN_PARTITIONS:-23}"

usage() {
  cat <<'USAGE'
------------------------------------------------------------------
PR #7  intra.broker.disk.balance.threshold -- an intra-broker disk band of its own
   pr    $BUILDS_DIR/cc-pr7       the PR's two commits rebased onto current main
   base  $BUILDS_DIR/cc-pr7-base  that same main, 3cb54bb0 -- the exact rebase target

 On `stacked` the intra-broker band is avg*(1 +/- (thr-1)*0.9) around ~557 MB:
   1.1 -> [507, 607] MB  no layout reaches it (3 big replicas for 4 disks)
   1.4 -> [357, 758] MB  reachable: one big per disk, the hot/idle ones on d4
 so 1.1 = "strict, cannot be satisfied" and 1.4 = "loose, 6 moves and FIXED".

 the regression check -- with the key unset nothing may change
  1  base vs pr at disk.balance.threshold=1.4, the new key UNSET.
     Expect: identical plans -- same moves, same MB, same partitions, same
     per-disk result, same goal statuses.
  2  the same at disk.balance.threshold=1.1. Expect: identical again, and
     both VIOLATED.

 the headline -- move one band without moving the other
  3  pr at disk.balance.threshold=1.1 + intra.broker.disk.balance.threshold=1.4.
     Expect: scenario 1's LOOSE intra plan while disk.balance.threshold keeps
     the shipped 1.1. On base this pair of outcomes is unreachable.
  4  pr at disk.balance.threshold=1.4 + intra.broker.disk.balance.threshold=1.1.
     Expect: scenario 2's STRICT intra plan while disk.balance.threshold stays
     loose. The mirror image.
  5  intra pinned at 1.4, disk.balance.threshold swept 1.1 -> 1.4 -> 2.0.
     Expect: one plan, three times -- the intra goal no longer reads it at all.

 the other half -- the inter-broker goal must still read disk.balance.threshold
  6  DiskUsageDistributionGoal (inter-broker) with broker 1 declared at 8000 MB
     per disk, which puts it out of band at 1.1 and inside it at 1.4.
     Expect: the verdict tracks disk.balance.threshold and is unmoved by the
     new key -- so the two really are independent in both directions.

 validation and visibility
  7  values the config must reject: 0.9, and a non-numeric one. Plus 1.0, the
     boundary the validator allows. Expect: CC refuses to start on the bad
     ones, naming the key.
  8  what can an operator actually see? The effective value, on both builds,
     through /state, the merged config and the log.

  9  the knob's resolution: disk.balance.threshold pinned at the shipped 1.1,
     intra swept 1.1 -> 1.2 -> 1.3 -> 1.35 -> 1.4. Expect a monotone walk from
     "2 moves, VIOLATED" to "6 moves, FIXED", and the step where this cluster
     flips -- which is the number an operator would actually be hunting for,
     and on main is not reachable without moving the inter-broker band too.

  reset   PR build, lab defaults, ./load.sh back on

Output: pr7/runs/<label>.json plus the printed report.
------------------------------------------------------------------
USAGE
}

cc() { "$LAB/pr7/cc.sh" "$@"; }
plan() { python3 "$LAB/pr7/plan.py" "$@"; }
ready() { wait_model_ready "$MINP" 600 || { echo "FATAL: model never became ready"; exit 1; }; }

# capture <label> <side> <disk> [intra] [--inter]  -- switch, warm up, capture
grab() {
  local label="$1" side="$2" disk="$3" intra="" inter=""
  shift 3
  case "${1:-}" in --inter) inter=--inter ;; "" ) ;; *) intra="$1"; shift; [ "${1:-}" = --inter ] && inter=--inter ;; esac
  cc "$side" "$disk" $intra || exit 1
  ready
  plan capture "$label" $inter
}

s1() {
  hr; echo "1  regression at disk.balance.threshold=1.4, new key unset"; hr
  grab base-1.4      base 1.4
  grab pr-1.4-unset  pr   1.4
  hr; plan diff base-1.4 pr-1.4-unset
}

s2() {
  hr; echo "2  regression at disk.balance.threshold=1.1, new key unset"; hr
  grab base-1.1      base 1.1
  grab pr-1.1-unset  pr   1.1
  hr; plan diff base-1.1 pr-1.1-unset
}

s3() {
  hr; echo "3  intra LOOSE (1.4) while disk.balance.threshold stays strict (1.1)"; hr
  [ -f "$RUNS/base-1.4.json" ] || grab base-1.4 base 1.4
  grab pr-1.1-intra1.4 pr 1.1 1.4
  hr; echo "  against the loose plan main can only reach by loosening BOTH:"
  plan diff base-1.4 pr-1.1-intra1.4
  hr; echo "  against what main does at disk.balance.threshold=1.1 (what the PR had to beat):"
  [ -f "$RUNS/base-1.1.json" ] || grab base-1.1 base 1.1
  plan diff base-1.1 pr-1.1-intra1.4
}

s4() {
  hr; echo "4  intra STRICT (1.1) while disk.balance.threshold stays loose (1.4)"; hr
  [ -f "$RUNS/base-1.1.json" ] || grab base-1.1 base 1.1
  grab pr-1.4-intra1.1 pr 1.4 1.1
  hr; echo "  against the strict plan main can only reach by tightening BOTH:"
  plan diff base-1.1 pr-1.4-intra1.1
  hr; echo "  against what main does at disk.balance.threshold=1.4:"
  [ -f "$RUNS/base-1.4.json" ] || grab base-1.4 base 1.4
  plan diff base-1.4 pr-1.4-intra1.1
}

s5() {
  hr; echo "5  intra pinned at 1.4, disk.balance.threshold swept"; hr
  [ -f "$RUNS/pr-1.1-intra1.4.json" ] || grab pr-1.1-intra1.4 pr 1.1 1.4
  grab pr-1.4-intra1.4 pr 1.4 1.4
  grab pr-2.0-intra1.4 pr 2.0 1.4
  hr; plan diff pr-1.1-intra1.4 pr-1.4-intra1.4
  hr; plan diff pr-1.4-intra1.4 pr-2.0-intra1.4
}

s6() {
  hr; echo "6  the INTER-broker DiskUsageDistributionGoal, broker 1 at 8000 MB/disk"; hr
  echo "  broker 1 declared 20% smaller raises its DiskPct to ~6.95% against a"
  echo "  cluster mean of ~5.98%: outside the 1.1 band [5.44, 6.51], inside 1.4's"
  echo "  [3.82, 8.13]. Nothing on Kafka's side changes -- only the capacity file."
  export CAP=b1-8000
  grab inter-disk1.1-intra1.4 pr 1.1 1.4 --inter
  grab inter-disk1.4-intra1.1 pr 1.4 1.1 --inter
  grab inter-disk1.1-intra1.1 pr 1.1 1.1 --inter
  unset CAP
  hr; echo "  same disk.balance.threshold (1.1), different intra -- must be IDENTICAL:"
  plan diff inter-disk1.1-intra1.4 inter-disk1.1-intra1.1
  hr; echo "  same intra is not what matters; disk.balance.threshold 1.1 vs 1.4 -- must DIFFER:"
  plan diff inter-disk1.1-intra1.4 inter-disk1.4-intra1.1
}

# try_start <value> -- write the overlay by hand and see whether CC survives it.
# No `timeout` on stock macOS (not even gtimeout), and lib.sh runs under `set -e`,
# so this polls three outcomes instead: a config error in the log, :9090
# answering, or the process gone.
try_start() {
  local val="$1" line
  if [ -z "$val" ]; then line="# unset"; else line="intra.broker.disk.balance.threshold=$val"; fi
  local active="$RUNS/overlay-validate.properties"
  sed -e "s|@DISK_THRESHOLD@|1.4|" -e "s|@INTRA_LINE@|$line|" \
      -e "s|@CAPACITY@|$LAB/cc/capacity-jbod.json|" \
      "$LAB/pr7/overlays/overlay-pr7.template.properties" > "$active"
  pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
  for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done
  ensure_build "$BUILDS_DIR/cc-pr7"
  rm -f "$LAB/cc/.running-pr7"
  mkdir -p "$RUNS/logs"
  local out="$RUNS/logs/validate-${val:-unset}.out"
  REPO=$BUILDS_DIR/cc-pr7 OVERLAY="$active" nohup "$LAB/start-cc.sh" > "$out" 2>&1 &
  local pid=$! verdict=timeout i
  for i in $(seq 1 45); do
    sleep 2
    if grep -qE 'ConfigException|IllegalArgumentException' "$out"; then verdict=refused; break; fi
    if curl -sS -m 3 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null; then verdict=started; break; fi
    if ! kill -0 "$pid" 2>/dev/null; then verdict=died; break; fi
  done
  printf '  %-10s ' "${val:-<unset>}"
  case "$verdict" in
    refused) echo "REFUSED at startup:"
             grep -oE '(ConfigException|IllegalArgumentException).*' "$out" | head -1 \
               | cut -c1-150 | sed 's/^/     /' ;;
    started) echo "accepted -- CC came up and is serving" ;;
    died)    echo "process exited with no config error -- tail:"; tail -3 "$out" | sed 's/^/     /' ;;
    *)       echo "neither up nor dead after 90 s -- see $out" ;;
  esac
  pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
  for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done
}

s7() {
  hr; echo "7  which values of intra.broker.disk.balance.threshold are accepted"; hr
  try_start 0.9
  try_start 0
  try_start -1
  try_start abc
  try_start 1.0
  echo
  echo "  (1.0 is allowed by atLeast(1); it makes the band avg*(1 +/- 0) -- a disk"
  echo "   is unbalanced unless it is exactly at the mean, which no layout is.)"
  echo "  restoring a working CC..."
  FORCE=1 cc pr 1.4 >/dev/null && echo "  pr build back on :9090"
}

s8() {
  hr; echo "8  what an operator can see of the value in force"; hr
  cc pr 1.4 1.25 || exit 1
  echo
  echo "  1. the merged properties file CC parsed -- the only place the value appears:"
  grep -nE '^(disk\.balance\.threshold|intra\.broker\.disk\.balance\.threshold)=' \
    "$LAB/cc/cruisecontrol-lab.properties" | tail -2 | sed 's/^/       /'
  echo
  echo "  2. /state?substates=analyzer:"
  curl -sS "$CC/state?substates=analyzer&json=true" | cut -c1-300 | sed 's/^/       /'
  n=$(curl -sS "$CC/state?substates=analyzer&json=true" | grep -c 'balance.threshold' || true)
  echo "       mentions of any balance threshold: $n"
  echo
  echo "  3. BalancingConstraint.toString() -- the PR adds the field to it."
  echo "     Callers of that toString() outside the class, in main (not test):"
  if grep -rn 'BalancingConstraint' $BUILDS_DIR/cc-pr7/cruise-control/src/main/java \
       | grep -v 'analyzer/BalancingConstraint.java' | grep -iE 'tostring|LOG\.' | sed 's/^/       /' | grep .; then
    :
  else
    echo "       none -- it is never logged and never returned by an endpoint"
  fi
  echo
  echo "  So: with the key SET, an operator reads it back out of the properties file."
  echo "  With it UNSET the effective intra band is disk.balance.threshold, and nothing"
  echo "  a running Cruise Control answers says which of the two is in force. That is"
  echo "  not a regression -- disk.balance.threshold was never exposed either -- but it"
  echo "  is new ambiguity, because now two keys can decide the same band."
}

reset() {
  hr; echo "reset"; hr
  FORCE=1 cc pr 1.4 || exit 1
  ./load.sh
}

s9() {
  hr; echo "9  intra swept with disk.balance.threshold pinned at 1.1"; hr
  for t in 1.1 1.2 1.3 1.35 1.4; do
    grab "pr-1.1-intra$t" pr 1.1 "$t" >/dev/null
    python3 - "$RUNS/pr-1.1-intra$t.json" "$t" <<'PY'
import json, sys
b = json.load(open(sys.argv[1]))
s = b["summary"]
g = {x["goal"]: x["status"] for x in b["goalSummary"]}
d4 = {f"b{x['Broker']}": round(v["DiskMB"]) for x in b["loadAfterOptimization"]["brokers"]
      for k, v in x["DiskState"].items() if k.endswith("d4")}
print(f"  intra={sys.argv[2]:<5} {s['numIntraBrokerReplicaMovements']} moves, "
      f"{s['intraBrokerDataToMoveMB']:>5} MB  "
      f"{g['IntraBrokerDiskUsageDistributionGoal']:<10} "
      f"d4 after: " + " ".join(f"{k}={v}" for k, v in sorted(d4.items())))
PY
  done
  echo
  echo "  disk.balance.threshold was 1.1 -- the shipped default -- for every row."
}

case "${1:-}" in
  1) s1 ;; 2) s2 ;; 3) s3 ;; 4) s4 ;; 5) s5 ;; 6) s6 ;; 7) s7 ;; 8) s8 ;; 9) s9 ;;
  reset) reset ;;
  "") usage ;;
  *) echo "no such scenario: $1"; usage; exit 1 ;;
esac
