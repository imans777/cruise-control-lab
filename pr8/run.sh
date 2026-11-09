#!/usr/bin/env bash
# PR #8 -- "Ignore capacity-config disks that are not among Kafka logdirs"
#   https://github.com/imans777/cruise-control/pull/8
#
#   ./pr8/run.sh        list the scenarios
#   ./pr8/run.sh N      run scenario N
#   ./pr8/run.sh reset   give every disk back, default capacity, PR build on :9090
#
# The PR decides which disks are in the cluster model and whose capacity is counted,
# so every scenario is some combination of (build) x (capacity config) x (which disk
# Kafka has), read back through /load?populate_disk_info=true and a dry run. Only
# scenario 3 executes.
. "$(dirname "$0")/../lib.sh"
need_docker
require_profile_built

RUNS="$LAB/pr8/runs"
mkdir -p "$RUNS"
MINP="${MIN_PARTITIONS:-23}"

usage() {
  cat <<'EOF'
------------------------------------------------------------------
PR #8  ignore capacity-config disks Kafka does not have, and drop a failed disk's capacity
   pr         0114606a  $BUILDS_DIR/cc-pr8              PR #8 head
   base       b2bea48e  $BUILDS_DIR/cc-pr10-base        its exact merge base
   nogoalfix  76f189e7  $BUILDS_DIR/cc-pr8-nogoalfix    PR #8 with ONLY the
              IntraBrokerDiskCapacityGoal change reverted. Lab-only, never
              pushed: it answers "is that half of the PR load-bearing?"

 the headline -- a disk in the capacity config that Kafka does not have
  1  PR build, broker 1's capacity config lists a d5 that is not in its
     log.dirs. Expect: a WARN naming d5, d5 absent from the model, broker 1
     back to 40000 MB, and no proposal that targets it.
  2  the same on BASE. Expect: d5 modelled ALIVE and empty, broker 1 at
     50000 MB, and a plan that fills d5 -- a log dir that does not exist.
  3  what that plan does when it runs (dryrun=false, BASE build). The only
     scenario here that executes. Expect: every move to d5 marked dead,
     the moves to real log dirs done, and the summary still reporting 100%.
     Resets the layout afterwards.

 a disk Kafka reports as FAILED
  4  fail b3/d1 (1663 MB, three big replicas) and read /load on both builds.
     Expect: base keeps the dead disk's 10000 MB in the broker, PR drops it.
  5  the same failure with broker 3 declared close to its real usage
     (capacity-tight-b3.json), on all THREE builds. Expect: base passes with
     an overstated capacity, nogoalfix fails "Insufficient disk capacity",
     PR passes -- and reports DiskPct > 100%, which is the documented
     consequence of dropping the capacity while the offline replicas stay.
  6  a failed log dir that the capacity config does not list at all
     (b3/d4 failed + capacity-no-b3d4.json). Expect: base 500 with a
     NullPointerException, PR 200 with d4 dead and no capacity change.
  7  remove_disks and a logdir demotion against a broker with a failed disk,
     on both builds. Expect: both answer, and only the capacity differs.

 control
  8  nothing failed, nothing phantom: base vs PR on the default capacity
     config. Expect: identical plans. This is the "did it change anything
     else?" check.

  9  the headline (1) and the tight failed-disk case (5) re-run on the
     REBASED build -- the four commits on top of current upstream main,
     which is what gets submitted. Expect: same numbers as 1 and 5.

 inter-broker -- the PR cannot reach this path, so the question is accuracy
 10  with b3/d1 failed, ask the same build the same question with and without
     disk info, and read an inter-broker plan's own load table. Expect: the
     inter-broker model has no disks at all and sizes broker 3 at its full
     configured capacity, dead disk included -- on BOTH builds.
 11  an inter-broker move whose destination ALREADY has a failed disk.
 12  the same move, with the destination's receiving log dir failed in the
     MIDDLE of the copy. Expect: ? -- a measurement, not a prediction.
     Both execute and displace replicas; both print their own recovery steps.

  reset        faildisk restore + default capacity + PR build
  check        just read the disk model on :9090 (./pr8/check.py)
  pr | base | nogoalfix | rebased [default|phantom|tight|nod4]   switch the build

Output: pr8/runs/<scenario>-*.{txt,json}, and the printed report.
Scenarios 4-7 fail a disk and restore it themselves (a restore restarts that
broker, so run ./elect.sh afterwards if leadership matters to you).
------------------------------------------------------------------
EOF
}

# ---------------------------------------------------------------- helpers

cc() { "$LAB/pr8/cc.sh" "$@"; }

ready() { wait_model_ready "$MINP" || { echo "FATAL: model never became ready"; exit 1; }; }

ccout() {  # the stdout of the build currently on :9090
  local side cap; read -r side cap < "$LAB/cc/.running-pr8"
  echo "$RUNS/logs/cc-$side-$cap.out"
}

warns() {  # warns <pattern> -- the PR's own WARN lines, from this build's stdout
  grep -E "$1" "$(ccout)" | tail -8 | sed 's/^/    /' || true
}

dry() {  # dry <label> <query>
  local label="$1" q="$2"
  echo "+ $q"
  "$LAB/ask.sh" -o "$RUNS/$label.txt" "$q" > "$RUNS/$label.full" 2>&1 || true
  head -1 "$RUNS/$label.full"
  echo "  -> $RUNS/$label.txt"
}

plan_summary() {  # plan_summary <label> -- the three numbers that matter, from a dry run
  python3 - "$RUNS/$1.txt" <<'PY'
import re, sys
t = open(sys.argv[1]).read()
if 'Insufficient disk capacity' in t or 'OptimizationFailureException' in t:
    for ln in t.splitlines():
        if 'Insufficient disk capacity' in ln or 'Exception' in ln:
            print('    REJECTED:', ln.strip()[:160]); break
    sys.exit(0)
m = re.search(r'Optimization has (\d+) inter-broker replica\((\d+) MB\) moves, (\d+) intra-broker '
              r'replica\((\d+) MB\) moves and (\d+) leadership moves with a cluster model of (\d+) recent', t)
if m:
    print(f'    inter-broker {m.group(1)} ({m.group(2)} MB)   intra-broker {m.group(3)} ({m.group(4)} MB)   '
          f'leadership {m.group(5)}   windows {m.group(6)}')
props = re.findall(r'\{(\S+?-\d+), oldLeader: \d+, (\[.*?\]) -> (\[.*?\])\}', t)
print(f'    proposals in the response: {len(props)}')
for p in props[:6]:
    print('      ', p[0], p[1], '->', p[2])
PY
}

logdir_rows() {  # logdir_rows <label> <broker> -- the per-log-dir rows of a verbose response
  python3 - "$RUNS/$1.txt" "$2" <<'PY'
import re, sys
want = sys.argv[2]
for ln in open(sys.argv[1]):
    if re.search(r'/var/lib/kafka/d\d', ln):
        print('    ', ln.rstrip()[:150])
PY
}

reset_all() {
  hr
  echo "reset: giving every disk back and putting the default capacity config on the PR build"
  "$LAB/faildisk.sh" restore || true
  cc pr default
  ready
  "$LAB/pr8/check.py" | tail -12 || true
}

# ---------------------------------------------------------------- scenarios

s_phantom() {  # s_phantom <base|pr>
  local side="$1"
  hr; echo "scenario: a capacity-config disk Kafka does not have -- build '$side'"; hr
  cc "$side" phantom
  ready
  echo
  "$LAB/pr8/check.py" --json "$RUNS/phantom-$side-load.json" || true
  echo
  # Only a cluster model built WITH disk info reaches this code, so the WARN appears
  # when check.py calls /load?populate_disk_info=true -- never before it.
  echo "the PR's own WARN line (nothing on base, by definition):"
  warns 'Ignoring disk'
  echo
  dry "phantom-$side-rebalance" "rebalance?rebalance_disk=true&dryrun=true&verbose=true"
  plan_summary "phantom-$side-rebalance"
  echo "  per-log-dir rows of the AFTER table (does d5 get filled?):"
  logdir_rows "phantom-$side-rebalance" 1
}

s_faildisk() {  # s_faildisk <base|pr> <capacity> <broker> <disk>
  local side="$1" cap="$2" b="$3" d="$4"
  hr; echo "scenario: Kafka reports b$b/$d FAILED -- build '$side', capacity '$cap'"; hr
  "$LAB/faildisk.sh" status | grep -q "nothing failed" && "$LAB/faildisk.sh" "$b" "$d"
  cc "$side" "$cap"
  ready
  echo
  "$LAB/pr8/check.py" --json "$RUNS/fail-$side-$cap-load.json" || true
  echo
  dry "fail-$side-$cap-rebalance" "rebalance?rebalance_disk=true&dryrun=true&verbose=true"
  plan_summary "fail-$side-$cap-rebalance"
}

case "${1:-}" in
  1) s_phantom pr ;;
  2) s_phantom base ;;
  3) "$LAB/pr8/exec-phantom.sh" ;;
  4) s_faildisk base default 3 d1; s_faildisk pr default 3 d1
     echo; echo "restoring b3/d1"; "$LAB/faildisk.sh" restore ;;
  5) s_faildisk base tight 3 d1; s_faildisk nogoalfix tight 3 d1; s_faildisk pr tight 3 d1
     echo; echo "restoring b3/d1"; "$LAB/faildisk.sh" restore ;;
  6) s_faildisk base nod4 3 d4; s_faildisk pr nod4 3 d4
     echo; echo "restoring b3/d4"; "$LAB/faildisk.sh" restore ;;
  7) hr; echo "scenario: the other two disk-info endpoints, with b3/d1 failed"; hr
     "$LAB/faildisk.sh" status | grep -q "nothing failed" && "$LAB/faildisk.sh" 3 d1
     for side in base pr; do
       cc "$side" default; ready
       hr; echo "build '$side'"
       dry "rd-$side-removedisks" "remove_disks?brokerid_and_logdirs=1-/var/lib/kafka/d2&dryrun=true"
       plan_summary "rd-$side-removedisks"
       dry "rd-$side-demote" "demote_broker?brokerid_and_logdirs=3-/var/lib/kafka/d2&dryrun=true"
       plan_summary "rd-$side-demote"
       echo "    broker 3 capacity as this build sees it:"
       python3 -c "
import json, subprocess
d = json.loads(subprocess.run(['curl','-sS','-m','30',
    '$CC/load?populate_disk_info=true&json=true'], capture_output=True, text=True).stdout)
for b in d['brokers']:
    if b['Broker'] == 3:
        print(f\"      DiskCapacityMB {b['DiskCapacityMB']}  DiskMB {b['DiskMB']:.1f}  DiskPct {b['DiskPct']:.2f}%\")"
     done
     echo; echo "restoring b3/d1"; "$LAB/faildisk.sh" restore ;;
  8) hr; echo "control: default capacity, nothing failed -- base vs PR"; hr
     for side in base pr; do
       cc "$side" default; ready
       dry "control-$side-rebalance" "rebalance?rebalance_disk=true&dryrun=true&verbose=true"
       plan_summary "control-$side-rebalance"
     done
     echo; echo "diff of the two plans (proposal lines only):"
     diff <(grep -oE '\{\S+-[0-9]+, oldLeader: [0-9]+, \[.*\] -> \[.*\]\}' "$RUNS/control-base-rebalance.txt" | sort) \
          <(grep -oE '\{\S+-[0-9]+, oldLeader: [0-9]+, \[.*\] -> \[.*\]\}' "$RUNS/control-pr-rebalance.txt" | sort) \
       && echo "    identical" ;;
  9) s_phantom rebased
     s_faildisk rebased tight 3 d1
     echo; echo "restoring b3/d1"; "$LAB/faildisk.sh" restore ;;
  10) "$LAB/pr8/interview.sh" "${2:-rebased}"
      echo; echo "restoring b3/d1"; "$LAB/faildisk.sh" restore ;;
  11) "$LAB/pr8/exec-interfail.sh" pre ;;
  12) "$LAB/pr8/exec-interfail.sh" mid ;;
  reset) reset_all ;;
  check) "$LAB/pr8/check.py" || true ;;
  pr|base|nogoalfix|rebased) cc "$@" ;;
  ""|-h|--help|help) usage ;;
  *) echo "unknown scenario: $1"; usage; exit 1 ;;
esac
