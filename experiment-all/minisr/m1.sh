#!/usr/bin/env bash
# M1 -- #13's MinISR brake with the cluster's current min ISR (./minisr.sh), on the running data set (./kver.sh).
#
#   ./experiment-all/minisr/m1.sh [rf2|rf3] [upstream]
#
# pr13 scenario 9 ("a follower that really falls behind") with experiment-all serving (pr13's v2 cell, adjuster on). Broker 3's
# CPU is cut to 0.05 core first (PRESTARVE), its lagt followers (~7.8 MB/s of produce) drop out of the ISR, then a throttled
# rebalance of hot starts: every movement to or from broker 3 meets the brake from its first check.
#   rf2 (lagt RF 2 on [2,3]): min ISR 1 -> AtMinISR (what pr13 was tested with); min ISR 2 -> UnderMinISR
#   rf3 (lagt RF 3 on [2,3,1], the usual production setting): min ISR 2 -> AtMinISR
# upstream (M2): also turn on upstream's MinISR check (off by default; it only runs with the inter-broker concurrency adjuster on):
#   UnderMinISR without offline replicas -> cancel the execution; AtMinISR -> lower the concurrency of every broker of the partition.
# Alongside, every 10 s: ISR / ELR / high watermark of lagt, and what kafka_cluster_state lists under-min-isr.
# Output: runs/m1-<data set>-minisr<N>-<rf>.txt (the scenario) and ...-samples.txt (the sampler).
cd "$(dirname "$0")/../.." && . ./lib.sh
set +e +o pipefail
RF="${1:-rf2}"; UP="${2:-}"
case "$RF" in rf2) ASSIGN=2:3,2:3,2:3 ;; rf3) ASSIGN=2:3:1,2:3:1,2:3:1 ;; *) echo "usage: $0 [rf2|rf3]"; exit 1 ;; esac
M=$(./experiment-all/minisr/minisr.sh | /usr/bin/grep -oE 'hot min.insync.replicas=[0-9]' | cut -d= -f2)
[ -n "$M" ] || { echo "FATAL: cannot read hot's min ISR"; exit 1; }
R="$LAB/experiment-all/minisr/runs"; mkdir -p "$R"
TAG="m1-$KSET-minisr$M-$RF${UP:+-$UP}"
T0=$(date '+%Y-%m-%d %H:%M:%S')
echo "$TAG: $(./experiment-all/minisr/minisr.sh)"

echo "  Cruise Control: experiment-all in pr13's v2 cell (adjuster on), started after the min ISR is set"
EA_REPO="$BUILDS_DIR/cc-ea-lab" EA_REPLACES=$BUILDS_DIR/cc-pr13-v2 ./pr13/cc.sh v2 2>&1 | tail -2 | sed 's/^/  /'
if [ "$UP" = upstream ]; then
  echo "  upstream's MinISR check on: $(curl -sS -m 30 -X POST "$CC/admin?enable_concurrency_adjuster_for=inter_broker_replica&min_isr_based_concurrency_adjustment=true&json=true" | cut -c1-300)"
fi

(
  while :; do
    hw=$(K kafka-get-offsets.sh --bootstrap-server kafka1:9092 --topic lagt --time -1 2>/dev/null | sort | tr '\n' ' ')
    isr=$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic lagt 2>/dev/null | awk '/Partition:/ {
            p=$4; i=""; e="-"; for (k=1;k<=NF;k++) { if ($k=="Isr:") i=$(k+1); if ($k=="Elr:") e=($(k+1)=="LastKnownElr:" ? "" : $(k+1)) }
            printf "p%s isr %s elr %s  ", p, i, e }')
    umi=$(curl -sS -m 5 "$CC/kafka_cluster_state?json=true" 2>/dev/null | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)["KafkaPartitionState"]["under-min-isr"]
    print(len(d), ",".join(sorted("%s-%s" % (x["topic"], x["partition"]) for x in d))[:120])
except Exception as e:
    print("?")' 2>/dev/null)
    echo "$(date +%T) | $isr| hw $hw| CC under-min-isr: $umi"
    sleep 10
  done
) > "$R/$TAG-samples.txt" 2>&1 &
SAMPLER=$!

LAGT_MINISR="$M" LAGT_ASSIGN="$ASSIGN" PRESTARVE=1 STARVE_SECS="${STARVE_SECS:-240}" ./pr13/run.sh 9 > "$R/$TAG.txt" 2>&1
kill $SAMPLER 2>/dev/null

hr; echo "$TAG done"
/usr/bin/grep -E 'POSTed|plan:|starve|cut to|Execution (succeeded|failed|stopped)|MinISR|minISR|out of sync|NO_TASK' "$R/$TAG.txt" \
  | sed 's/^/  /' | cut -c1-200 | head -40
echo "  Cruise Control's MinISR decisions since $T0:"
awk -v t0="[$T0" 'substr($0,1,20) >= t0' logs/kafkacruisecontrol.log \
  | /usr/bin/grep -E 'recommended cancelling|Stop the ongoing execution as per|decreased the .* concurrency|while their replicas of|MinISR partitions being out of sync|Execution (succeeded|failed|stopped)|stopped by user|Stopping execution' \
  | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /; s/ \(com\.linkedin[^)]*\)$//' | cut -c1-200 | uniq -c | head -30
echo "  samples: $R/$TAG-samples.txt"
