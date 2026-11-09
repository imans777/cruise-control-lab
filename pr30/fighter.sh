#!/usr/bin/env bash
# An external writer that keeps re-applying ONE BROKER's replication throttle rate while Cruise Control is
# trying to remove it -- the "config changed outside of Cruise Control" case PR #30's WARN names, and the way
# to make a read-back never converge on purpose.
#
#   ./pr30/fighter.sh start [broker] [rate]   re-add leader/follower.replication.throttled.rate every ~3 s
#                                             (default broker 1, 16777216 = what the scenarios request)
#   ./pr30/fighter.sh stop                    stop the loop (leaves the value in place)
#   ./pr30/fighter.sh restore [broker]        delete exactly the rate keys that are set on that broker
#
# Why a BROKER key (measured 2026-10-26): a TOPIC throttled.replicas DELETE reads back clean on Cruise
# Control's very first read, milliseconds later, so a writer re-adding every few seconds never wins. A
# BROKER rate DELETE on Kafka 3.7.2 reads back STALE first and is retried 10 s later -- a writer that
# re-adds within that window wins every time, and the clear can never converge.
# The value equals what Cruise Control SETs, so its setThrottles verifies normally; only the DELETE is
# fought. The loop runs INSIDE kafka1 and polls a stop file (killing the host-side client is not enough).
. "$(dirname "$0")/../lib.sh"
B="${2:-1}"; R="${3:-16777216}"
STOPF=/tmp/pr30-fighter.stop
case "${1:-}" in
  start)
    docker compose exec -T kafka1 bash -c "rm -f $STOPF"
    docker compose exec -T -d kafka1 bash -c "while [ ! -f $STOPF ]; do
      /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name $B \
        --add-config leader.replication.throttled.rate=$R,follower.replication.throttled.rate=$R >/dev/null 2>&1
      sleep 3; done"
    echo "  fighter started on broker $B's rate ($R, every ~3 s)" ;;
  stop)
    docker compose exec -T kafka1 bash -c "touch $STOPF"
    sleep 6; echo "  fighter stopped" ;;
  restore)
    present=$(K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers --entity-name "$B" \
      | grep -oE '(leader|follower)\.replication\.throttled\.rate' | sort -u | paste -sd, - || true)
    [ -n "$present" ] && K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name "$B" --delete-config "$present" >/dev/null
    echo "  broker $B: deleted [${present:-nothing}]" ;;
  *) sed -n '2,16p' "$0" ;;
esac
