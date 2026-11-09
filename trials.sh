#!/usr/bin/env bash
# Repeat the disk-rebalance dry run N times and tally the goal statuses.
#
#   ./trials.sh [N] [label]            -> runs/trials-<label>.tsv
#   PR=16 ./trials.sh [N] [label]      -> pr16/runs/   (see OUT_DIR in lib.sh)
#
# Why this exists: the goal status in the response is CLUSTER-WIDE and binary --
# one marginal disk on one broker flips a goal from FIXED to VIOLATED. With `fast`
# partitions growing ~1 MB/s between retention sweeps, consecutive runs of the SAME
# config can disagree. A single dry run therefore proves nothing about goal order;
# only a distribution does.
. "$(dirname "$0")/lib.sh"
N="${1:-6}"; LABEL="${2:-run}"
out="$OUT_DIR/trials-$LABEL.tsv"; : > "$out"

echo "goal order in effect:"
grep -E '^intra\.broker\.goals=' cc/cruisecontrol-lab.properties | tail -1 \
  | sed 's/com.linkedin.kafka.cruisecontrol.analyzer.goals.//g;s/^/  /'
hr
for i in $(seq 1 "$N"); do
  curl -s -D /tmp/t.h -X POST "$CC/rebalance?rebalance_disk=true&dryrun=true&verbose=true" -o /tmp/t.txt
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/t.h | tr -d '\r')
  for _ in $(seq 1 40); do
    curl -s -X POST -H "User-Task-ID: $id" \
      "$CC/rebalance?rebalance_disk=true&dryrun=true&verbose=true" -o /tmp/t.txt
    grep -q 'Optimization has' /tmp/t.txt && break
    sleep 5
  done
  mv=$(grep -oE '[0-9]+ intra-broker replica\([0-9]+ MB\)' /tmp/t.txt | head -1)
  cap=$(grep -oE 'IntraBrokerDiskCapacityGoal\([A-Z-]+\)'          /tmp/t.txt | head -1 | grep -oE '\([A-Z-]+\)' | tr -d '()')
  usg=$(grep -oE 'IntraBrokerDiskUsageDistributionGoal\([A-Z-]+\)' /tmp/t.txt | head -1 | grep -oE '\([A-Z-]+\)' | tr -d '()')
  io=$(grep -oE 'IntraBrokerDiskIORateDistributionGoal\([A-Z-]+\)' /tmp/t.txt | head -1 | grep -oE '\([A-Z-]+\)' | tr -d '()')
  printf '%s\t%s\t%s\t%s\n' "$mv" "$cap" "$usg" "$io" >> "$out"
  printf '  %-2s %-38s cap=%-9s usage=%-9s io=%s\n' "$i" "$mv" "$cap" "$usg" "$io"
  sleep 25
done
hr
echo "tally over $N runs:"
names=(x x Capacity Usage IORate)
for g in 2 3 4; do
  printf '  %-10s ' "${names[$g]}"
  cut -f"$g" "$out" | sort | uniq -c | sort -rn | awk '{printf "%s=%s  ", $2, $1}'
  echo
done
printf '  %-10s ' "BOTH FIXED"
awk -F'\t' '$3=="FIXED" && $4=="FIXED"' "$out" | wc -l | tr -d ' '
