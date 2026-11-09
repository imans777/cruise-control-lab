#!/usr/bin/env bash
# Phase E integrations on experiment-all, read over JMX (the sensors exist only there). Serves the tip copy
# $BUILDS_DIR/cc-ea-lab (EA_PRE35=<copy> for another one) through pr2's `pr` cell, with JMX on 9099.
#
#   ./experiment-all/sE.sh        run it (~8 min, EXECUTES pr2's scenario 1); output also in experiment-all/runs/sE-<sha>.log
#
#   1  (Integration PR#24 -> PR#26) every live per-anomaly-type self-healing sensor is in Sensors.md -- the three
#      intra_broker_goal_violation ones included -- and Sensors.md documents no Executor/AnomalyDetector sensor that is
#      not live
#   2  (Integration PR#29 -> PR#2) pr2's scenario 1 stops a disk rebalance once 100 MB of a move is copied, and #2 rolls
#      the in-flight moves back. partition-data-movement-rate-MB must grow by about what was copied before the stop,
#      not by the full size of the rolled-back partitions; ongoing-execution-intra-broker-data-movement-completed-MB
#      stays 0
EA=${EA_PRE35:-$BUILDS_DIR/cc-ea-lab}
export EA_REPO="$EA" EA_REPLACES="$BUILDS_DIR/cc-pr2" JMX_PORT=9099
. "$(dirname "$0")/../lib.sh"
SHA=$(git -C "$EA" rev-parse --short=8 HEAD)
OD="$LAB/experiment-all/runs/sE-$SHA"; mkdir -p "$OD"
OUT="$LAB/experiment-all/runs/sE-$SHA.log"
# JAVA comes from lib.sh
jmx() { "$JAVA" -cp "$LAB/pr24/jmx" Pr24Jmx dump 2>/dev/null || true; }
attr() {  # <dump file> <mbean name> <attribute>
  awk -F'\t' -v n="$2" -v a="$3" '$1==n && $2==a {print $4}' "$1" | head -1
}
verdict() { if eval "$2"; then echo "  PASS  $1"; else echo "  FAIL  $1"; fi; }

{
  hr; echo "Phase E on experiment-all $SHA ($(basename "$EA")), JMX 9099"; hr
  { "$LAB/pr2/cc.sh" pr 2>&1 || true; } | sed 's/^/  /' | tail -2
  wait_model_ready 23 400 || true

  echo "  1  Sensors.md vs the live sensors (24->26)"
  jmx > "$OD/mbeans-idle.tsv"
  python3 - "$EA/docs/wiki/User Guide/Sensors.md" "$OD/mbeans-idle.tsv" > "$OD/docs-vs-live.txt" <<'PY'
import re, sys
doc = set(re.findall(r"kafka\.cruisecontrol:name=((?:Executor|AnomalyDetector)\.[A-Za-z0-9_.\-]+)", open(sys.argv[1]).read()))
live = {l.split("\t")[0] for l in open(sys.argv[2]) if l.startswith(("Executor.", "AnomalyDetector."))}
per_type = {n for n in live if re.search(r"self-healing-(started|ended)-for-|ongoing-self-healing-duration-ms-for-", n)}
intra = sorted(n for n in per_type if n.endswith("intra_broker_goal_violation"))
print(f"live {len(live)}, documented {len(doc)}")
print(f"per-anomaly-type self-healing sensors live: {len(per_type)}; intra_broker_goal_violation ones: {intra}")
print(f"PER_TYPE_UNDOCUMENTED {sorted(per_type - doc)}")
print(f"INTRA_DOCUMENTED {len([n for n in intra if n in doc])}")
print(f"LIVE_NOT_DOCUMENTED {sorted(live - doc)}")
print(f"DOCUMENTED_NOT_LIVE {sorted(doc - live)}")
PY
  sed 's/^/     /' "$OD/docs-vs-live.txt" | cut -c1-260
  verdict "1a the three intra_broker_goal_violation self-healing sensors are live and documented" \
          "grep -q '^INTRA_DOCUMENTED 3$' '$OD/docs-vs-live.txt'"
  verdict "1b no live per-anomaly-type self-healing sensor is undocumented" \
          "grep -q '^PER_TYPE_UNDOCUMENTED \[\]$' '$OD/docs-vs-live.txt'"

  echo "  2  a stopped disk rebalance does not count its rolled-back moves as moved data (29->2)"
  jmx > "$OD/mbeans-before.tsv"
  c0=$(attr "$OD/mbeans-before.tsv" Executor.partition-data-movement-rate-MB Count)
  # sample the intra gauges while the execution runs (the total is reset to 0 once it ends)
  ( while true; do
      f=$(mktemp); jmx > "$f"
      printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$(date +%T)" "$(attr "$f" Executor.partition-data-movement-rate-MB Count)" \
        "$(attr "$f" Executor.ongoing-execution-intra-broker-data-movement-total-MB Value)" \
        "$(attr "$f" Executor.ongoing-execution-intra-broker-data-movement-finished-MB Value)" \
        "$(attr "$f" Executor.ongoing-execution-intra-broker-data-movement-completed-MB Value)" \
        "$(attr "$f" Executor.partition-movement-MB-per-second Value)"
      rm -f "$f"; sleep 3
    done ) > "$OD/samples.tsv" 2>/dev/null &
  sampler=$!
  { "$LAB/pr2/run.sh" 1 2>&1 || true; } | sed 's/^/     | /' | { grep -E 'stop|DEAD|future|idle|copied|original|PASS|FAIL' || true; } | cut -c1-200 | tail -12
  sleep 8; kill "$sampler" 2>/dev/null || true; wait "$sampler" 2>/dev/null || true
  jmx > "$OD/mbeans-after.tsv"
  c1=$(attr "$OD/mbeans-after.tsv" Executor.partition-data-movement-rate-MB Count)
  total=$(awk -F'\t' '$3 ~ /^[0-9]+$/ && $3 > m {m=$3} END {print m+0}' "$OD/samples.tsv")
  finished=$(awk -F'\t' '$4 ~ /^[0-9]+$/ && $4 > m {m=$4} END {print m+0}' "$OD/samples.tsv")
  completed=$(awk -F'\t' '$5 ~ /^[0-9]+$/ && $5 > m {m=$5} END {print m+0}' "$OD/samples.tsv")
  delta=$(( ${c1:-0} - ${c0:-0} ))
  echo "     intra-broker data of the execution: total ${total} MB, finished ${finished} MB, completed ${completed} MB"
  echo "     partition-data-movement-rate-MB grew by ${delta} MB over the execution (count ${c0} -> ${c1})"
  echo "     last partition-movement-MB-per-second: $(tail -1 "$OD/samples.tsv" | cut -f6)"
  verdict "2a the execution was a real one (total > 0 MB; the gauges reset once it ends)" "[ '$total' -gt 0 ]"
  verdict "2b the meter grew by less than half of the rolled-back data (it counts only what was copied)" \
          "[ '$delta' -lt \$(( $total / 2 )) ]"
  verdict "2c completed-MB stayed 0 (no move completed)" "[ '$completed' -eq 0 ]"
  ./throttle.sh 4 > /dev/null 2>&1 || true
  ./throttle.sh 2>/dev/null | sed -n '/^  broker/p' | sed 's/^/  log-dir throttle after: /'
} 2>&1 | tee "$OUT"
