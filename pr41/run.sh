#!/usr/bin/env bash
# PR #41 (upstream #2492, issue #2491): topic_configuration's loadBeforeOptimization must be the cluster as it is,
# not the cluster after the replication factor change. DRY RUNS ONLY: nothing here moves a replica.
#
#   ./pr41/run.sh 1     hot  RF 2 -> 1   (decrease)  on the cell serving :9090
#   ./pr41/run.sh 2     hot  RF 2 -> 3   (increase)
#   ./pr41/run.sh 3     big  RF 3 -> 2   (decrease)
#   ./pr41/run.sh all   1-3 on the cell serving :9090
#   ./pr41/run.sh ab    1-3 on each cell in turn: base, main, pr (ends on pr)
#
# Each item prints, per broker: Replicas / DiskMB / FollowerNwInRate of GET /load ("now"), of loadBeforeOptimization
# and of loadAfterOptimization, then two checks:
#   before == now   every broker's replica count matches /load exactly (DiskMB within 2 %, it drifts under load)
#   after has RF    the replicas after optimization are now's plus partitions x (new RF - old RF)
# On the base cell "before == now" FAILS: that is the bug.
. "$(dirname "$0")/../lib.sh"
PRN=41; . "$LAB/prkit.sh"

item() {
  local n="$1" topic rf_old rf_new
  case "$n" in
    1) topic=hot; rf_old=2; rf_new=1 ;;
    2) topic=hot; rf_old=2; rf_new=3 ;;
    3) topic=big; rf_old=3; rf_new=2 ;;
    *) echo "FATAL: item must be 1, 2 or 3"; exit 1 ;;
  esac
  local c; c=$(cell)
  case "$c" in base|pr|main) ;; *) echo "FATAL: :9090 is '$c', not a PR #41 cell (./pr41/cc.sh base|pr|main)"; exit 1 ;; esac
  hr; echo "item $n on cell '$c': $topic RF $rf_old -> $rf_new (dry run)"
  warm
  local now="$D/dry/$c-$n-load.json" dry="$D/dry/$c-$n-topic_configuration.json" code
  code=$(get "$now" "load?json=true")
  [ "$code" = 200 ] || { echo "  FATAL: /load answered $code"; head -c 400 "$now"; exit 1; }
  code=$(fetch "$dry" "topic_configuration?topic=$topic&replication_factor=$rf_new&dryrun=true&verbose=true&json=true&skip_rack_awareness_check=true")
  [ "$code" = 200 ] || { echo "  FATAL: topic_configuration answered $code"; head -c 600 "$dry"; echo; exit 1; }
  python3 - "$now" "$dry" "$(python3 "$LAB/plan/placement.py" topics | awk -v t="$topic" '$1==t{print $2}')" "$rf_old" "$rf_new" <<'PY'
import json, sys
now_f, dry_f, parts, rf_old, rf_new = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
def by_broker(load):
    return {b["Broker"]: b for b in load["brokers"]}
now = by_broker(json.load(open(now_f)))
dry = json.load(open(dry_f))
before, after = by_broker(dry["loadBeforeOptimization"]), by_broker(dry["loadAfterOptimization"])
cols = ("Replicas", "DiskMB", "FollowerNwInRate")
print(f"  {'broker':<7}" + "".join(f"{w:<30}" for w in ("now (GET /load)", "loadBeforeOptimization", "loadAfterOptimization")))
fmt = lambda b: f"{b['Replicas']:>3} rep {b['DiskMB']:>8.1f} MB {b['FollowerNwInRate']:>7.1f} KB/s"
for k in sorted(now):
    print(f"  {k:<7}" + "".join(f"{fmt(x[k]):<30}" for x in (now, before, after)))
ok_before = all(before[k]["Replicas"] == now[k]["Replicas"]
                and abs(before[k]["DiskMB"] - now[k]["DiskMB"]) <= max(1.0, 0.02 * now[k]["DiskMB"]) for k in now)
want = sum(b["Replicas"] for b in now.values()) + parts * (rf_new - rf_old)
got = sum(b["Replicas"] for b in after.values())
print(f"  proposals: {len(dry.get('proposals', []))}")
print(f"  before == now : {'PASS' if ok_before else 'FAIL'}")
print(f"  after has RF  : {'PASS' if got == want else 'FAIL'} ({got} replicas after, expected {want})")
PY
}

case "${1:-}" in
  1|2|3) item "$1" ;;
  all)   for n in 1 2 3; do item "$n"; done ;;
  ab)    for c in base main pr; do "$PD/cc.sh" "$c"; for n in 1 2 3; do item "$n"; done; done ;;
  *)     sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
