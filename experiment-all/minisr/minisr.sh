#!/usr/bin/env bash
# The cluster's min.insync.replicas, on whichever data set runs (./kver.sh).
#
#   ./experiment-all/minisr/minisr.sh        show it (cluster default, and what hot / __CruiseControlMetrics resolve to)
#   ./experiment-all/minisr/minisr.sh 2      cluster default 2; __CruiseControlMetrics keeps 1 (topic override)
#   ./experiment-all/minisr/minisr.sh 1      back to the lab's 1
#
# Why the metrics topic keeps 1: the lab creates it at RF 2 on brokers 2 and 3, and the reporter writes with acks=all, so at
# min ISR 2 any lag on broker 2 or 3 would cut Cruise Control off its own metrics. A production metrics topic gets RF 3, or its
# own min ISR via the reporter's cruise.control.metrics.topic.min.insync.replicas -- the override plays that part.
# Kafka 4.x with ELR refuses to REMOVE the cluster-level value, so "1" sets it to 1 there; on 3.x it deletes it (server.properties
# says 1). Restart Cruise Control after a change: the executor caches each topic's value (concurrency.adjuster.min.isr.retention.ms).
cd "$(dirname "$0")/../.." && . ./lib.sh
set +e +o pipefail

kc() { K kafka-configs.sh --bootstrap-server kafka1:9092 "$@" 2>&1; }
resolved() { kc --entity-type topics --entity-name "$1" --describe --all | /usr/bin/grep -oE '^\s*min.insync.replicas=[0-9]+' | tr -d ' '; }
elr_on() { K kafka-features.sh --bootstrap-server kafka1:9092 describe 2>/dev/null | /usr/bin/grep -q 'eligible.leader.replicas.version.*FinalizedVersionLevel: 1'; }

case "${1:-}" in
  2)
    kc --entity-type brokers --entity-default --alter --add-config min.insync.replicas=2 | tail -1
    kc --entity-type topics --entity-name __CruiseControlMetrics --alter --add-config min.insync.replicas=1 | tail -1 ;;
  1)
    if elr_on; then kc --entity-type brokers --entity-default --alter --add-config min.insync.replicas=1 | tail -1
    else kc --entity-type brokers --entity-default --alter --delete-config min.insync.replicas | tail -1; fi
    kc --entity-type topics --entity-name __CruiseControlMetrics --alter --delete-config min.insync.replicas | tail -1 ;;
  "") ;;
  *) echo "usage: $0 [1|2]"; exit 1 ;;
esac
[ -n "${1:-}" ] && sleep 3
echo "$KSET: cluster default $(kc --entity-type brokers --entity-default --describe | /usr/bin/grep -oE 'min.insync.replicas=[0-9]+' | head -1 || true)" \
     "| ELR $(elr_on && echo on || echo off)" \
     "| hot $(resolved hot) | __CruiseControlMetrics $(resolved __CruiseControlMetrics)"
