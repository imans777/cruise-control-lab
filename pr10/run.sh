#!/usr/bin/env bash
# PR #10 -- the scenarios, as a numbered menu. No query strings, no flags.
#
#   ./pr10/run.sh        list them
#   ./pr10/run.sh 1      run scenario 1
#   ./pr10/run.sh all    run all of them
#
# Each scenario restarts Cruise Control itself, once per build it needs, waits
# for the cluster model, takes the measurements and prints the comparison. A run
# is 3-6 minutes because every restart pays the ~75 s warm-up again
# (NoopSampleStore), and the many-disks one is slower still.
#
# Everything here is dryrun=true. Nothing in this file executes a rebalance.
. "$(dirname "$0")/../lib.sh"
require_profile_built

SWAPOV=pr10/overlays/overlay-pr10-swap.properties
MANYOV=pr10/overlays/overlay-pr10-manydisks.properties

# What shape the cluster is in right now. Printed above the menu because every number
# below scales with the number of disks that can be balanced: a failed log dir is
# skipped by rebalanceForBroker, so it costs the busy loop nothing and silently moves
# the broker's whole band (GoalUtils.averageDiskUtilizationPercentage sums alive disks
# only). Knowing that before reading a result is the difference between "the PR changed
# something" and "the cluster did".
shape() {
  local dead
  dead=$(python3 - <<'PY'
import json, subprocess
out = subprocess.run(["docker", "compose", "exec", "-T", "kafka1",
                      "/opt/kafka/bin/kafka-log-dirs.sh", "--bootstrap-server",
                      "kafka1:9092", "--describe"],
                     capture_output=True, text=True, stdin=subprocess.DEVNULL).stdout.strip().splitlines()
if not out:
    print("?"); raise SystemExit
d = json.loads(out[-1])
bad = [f"b{b['broker']}/{ld['logDir'][-2:]}" for b in d["brokers"]
       for ld in b["logDirs"] if ld.get("error")]
alive = sum(len(b["logDirs"]) for b in d["brokers"]) - len(bad)
print(f"{alive} alive" + (f", FAILED: {' '.join(bad)} (./faildisk.sh restore)" if bad else ""))
PY
) || dead="?"
  echo "cluster: $dead   |   load: $(docker ps --format '{{.Names}}' | grep -c 'cclab-\(prod\|cons\)-') containers"
}

list() {
  shape
  cat <<'EOF'

PR #10 scenarios -- https://github.com/imans777/cruise-control/pull/10

  1  Slow vs fast, nothing is achievable
     disk.balance.threshold=1.0 makes the balanced band a single point, so no
     move and no swap is ever acceptable and EVERY ALIVE disk reaches the swap
     phase. Base pays a flat 500 ms per such disk for nothing; the PR gives up
     at once. A failed log dir is skipped (rebalanceForBroker tests isAlive), so
     the figure tracks the count in the "cluster:" line above.
     Expect: base ~500 ms x alive disks (6000 ms at 12, 5500 at 11), PR ~1 ms.

  2  Slow vs fast, at the shipped default
     disk.balance.threshold=1.1. The move phase fixes the big outliers; the
     disks it cannot fix still reach the swap phase.
     Expect: base ~4000 ms, PR ~1 ms, same plan.
     NOTE: this threshold sits ~1.5 MB from a feasibility edge on this cluster,
     so the two builds only produce the same plan while the cluster is frozen.
     The scenario stops the load itself and puts it back at the end. With the
     producers running the PLAN difference you would see is retention drift, not
     the PR -- that was checked, see pr10/README.md.

  3  Control -- the PR must change nothing
     disk.balance.threshold=1.4, where plain moves reach a balanced layout and
     no disk ever enters the swap phase.
     Expect: both builds identical, ~1 ms, 6 moves, FIXED.

  4  The one-way swap, and what the two fixes each do
     Runs base / c1 (the PR's FIRST commit only, so the busy loop is fixed and
     the one-way swap is not) / pr, on a capacity split that makes the goal
     reach a swap it ACCEPTS -- which the lab's own layout never does.
     Expect: base leaves the overloaded disk untouched and spends ~5500 ms;
     c1 relieves it by ~562 MB in ~1 ms; pr does the same plus the swap's second
     leg (2 more replica moves). Stops the load itself and puts it back at the end.

  5  How the busy loop scales with disk count
     The same as 1, but the capacity file also DECLARES 20 log dirs per broker
     that do not exist on the brokers. Disks come only from the capacity file
     (Broker.java), so Cruise Control models them as alive and empty, and each
     is too small for anything to be moved onto it -- they add 60 unbalanceable
     disks on top of whatever is alive.
     Expect: base ~36 s (72 x 500 ms), PR ~5 ms. Measured at 11, 12 and 72 disks
     the slope is 500 ms per disk flat, which is what turns into minutes on the
     80-broker x 10-disk cluster in upstream #2373.
EOF
}

# Scenarios 2 and 4 are decided by a few MB, and the `hot` replicas move by more
# than that while the producers run (retention deletes whole segments, which moves
# the broker average, which moves the band -- see pr10/README.md). So they freeze
# the cluster THEMSELVES and put the load back afterwards, including on Ctrl-C.
# Asking for ./stop-load.sh by hand was the earlier design and it was a trap: the
# same sentence that said to stop the load also said how to restore it, so the
# obvious reading was to run both and then the scenario, which is exactly the
# state it refuses to run in.
LOAD_STOPPED_BY_US=0

restore_load() {
  [ "$LOAD_STOPPED_BY_US" = 1 ] || return 0
  LOAD_STOPPED_BY_US=0
  hr
  echo "putting the producers and consumer groups back"
  if ./load.sh >/dev/null 2>&1; then
    echo "  load restored ($(docker ps --format '{{.Names}}' | grep -c 'cclab-\(prod\|cons\)-') containers)"
  else
    echo "  WARNING: ./load.sh failed -- run it by hand"
  fi
}

wait_sizes_stable() { python3 pr10/sizes.py wait; }

freeze() {
  if docker ps --format '{{.Names}}' | grep -q 'cclab-prod-'; then
    hr
    echo "this scenario is decided by a few MB, so the cluster has to be frozen first."
    echo "stopping the producers and consumer groups -- they are put back automatically"
    echo "at the end, including if you interrupt this."
    LOAD_STOPPED_BY_US=1
    trap restore_load EXIT INT TERM
    ./stop-load.sh | sed 's/^/  /'
  else
    echo "producers already stopped; leaving them that way"
  fi
  wait_sizes_stable
}

cell() {   # cell <side> <threshold> [overlay]
  local side="$1" thr="$2" ov="${3:-}"
  hr
  OVERLAY_SRC="$ov" ./pr10/cc.sh "$side" "$thr" debug >/dev/null 2>&1
  # measure.py waits for the cluster model itself, and refuses to measure without one.
  python3 pr10/measure.py "${RUNS:-3}" || return 1
}

scenario() {
  case "$1" in
    1) for s in base pr; do cell "$s" 1.0; done ;;
    2) freeze; for s in base pr; do cell "$s" 1.1; done ;;
    3) for s in base pr; do cell "$s" 1.4; done ;;
    4) freeze
       hr; echo "re-solving the capacity split against the CURRENT replica sizes"
       python3 pr10/swapcapacity.py write pr10/capacity-swap.json | tail -2
       for s in base c1 pr; do
         cell "$s" 1.4 "$SWAPOV" || return 1
         rm -rf "pr10/runs/$s-swap"; cp -r "pr10/runs/$s-thr1.4-swap" "pr10/runs/$s-swap"
       done
       hr; echo "resulting per-disk layout, base vs pr:"
       python3 pr10/disks.py pr10/runs/base-swap/run1.txt pr10/runs/pr-swap/run1.txt base pr
       hr; echo "and c1 (busy loop fixed, swap still one-way) vs pr -- this is the swap fix alone:"
       python3 pr10/disks.py pr10/runs/c1-swap/run1.txt pr10/runs/pr-swap/run1.txt c1 pr ;;
    5) RUNS=1; for s in base pr; do cell "$s" 1.0 "$MANYOV"; done ;;
    *) echo "no such scenario: $1"; list; exit 1 ;;
  esac
}

case "${1:-}" in
  "")  list ;;
  all) for n in 1 2 3 4 5; do scenario "$n"; done ;;
  *)   scenario "$1" ;;
esac
