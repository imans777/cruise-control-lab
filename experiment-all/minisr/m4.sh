#!/usr/bin/env bash
# M4 -- the experiment-all items where the ISR matters, rerun at the cluster's current min ISR (./minisr.sh 2 first), on the
# running data set (./kver.sh). Same runner as the 4.2.1 test (k421/batch3.sh: resets the lab between items).
#
#   ./experiment-all/minisr/m4.sh              everything below, log runs/batch-M4-<data set>.log
#   ./experiment-all/minisr/m4.sh 17 sD2.sh    just these steps
#
# Order: plain items first; the ones whose prep creates scratch topics (#15 needs lab-pr30-*, #38 needs lab-pr38-x) last, since
# scratch topics change ReplicaDistributionGoal plans. Those topics are deleted at the end.
cd "$(dirname "$0")/../.." && . ./lib.sh
EA='EA_REPO=$BUILDS_DIR/cc-ea-lab'
if [ $# -gt 0 ]; then STEPS=("$@"); else STEPS=(
  3 17 56                                   # a failed log dir, kafka3 down mid-move, rebalance_disk with an offline dir
  16 18 22 26 19 59                         # throttles: operator default, adjuster off, raised; stop mid-task; disk rollback; #39
  20 21                                     # #26 detection + self-heal
  sD2.sh
  "!$EA EA_REPLACES=\$BUILDS_DIR/cc-pr26 ./pr26/cc.sh detect >/dev/null 2>&1; ./experiment-all/sD6.sh"
  "!$EA EA_REPLACES=\$BUILDS_DIR/cc-pr2-dead ./pr2/outage.sh 1"
  "!$EA EA_REPLACES=\$BUILDS_DIR/cc-mixed ./pr13x9/cc.sh on && $EA EA_REPLACES=\$BUILDS_DIR/cc-mixed X9_STRATEGY=ThrottleAwareReplicaMovementStrategy ./pr13x9/run.sh converge both; ./pr13x9/run.sh restore"
  "!for n in 1 2 3 4 5; do $EA EA_REPLACES=\$BUILDS_DIR/cc-ea-lab-pr40 ./pr40/run.sh \$n; done"
  "!$EA EA_REPLACES=\$BUILDS_DIR/cc-ea-rf ./pr41/cc.sh pr && ./pr41/run.sh all"
  "!./pr5/run.sh prep; for n in 1 2 3 4 5 6 7 8; do $EA EA_REPLACES=\$BUILDS_DIR/cc-pr5 SIDES=pr ./pr5/run.sh \$n; done; ./pr5/run.sh clean"
  "!for n in 1 2 3 4 5 6 12 7 10 8 9 11; do $EA EA_REPLACES=\$BUILDS_DIR/cc-ea-lab-9aa7e46d CELL=ea18 ./prdemote/run.sh \$n; done"
  "!./pr30/run.sh prep" 43 46               # #15: kafka3 down at the restart; kill -9 + resume
  "!./pr38/run.sh prep" 58                  # #38: RF 1 -> 3 with the per-logdir limit
  "!for t in lab-pr30-fast lab-pr30-slow lab-pr38-x; do docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --delete --if-exists --topic \$t; done"
); fi
# Item logs are named after the data set; a min ISR other than 1 goes into the name too, or a rerun overwrites the logs at 1.
MI=$(./experiment-all/minisr/minisr.sh | /usr/bin/grep -oE "hot min.insync.replicas=[0-9]" | cut -d= -f2)
[ "${MI:-1}" != 1 ] && export EA_LOG_SUFFIX="-minisr$MI"
exec ./experiment-all/k421/batch3.sh "M4-$KSET${EA_LOG_SUFFIX:-}" "${STEPS[@]}"
