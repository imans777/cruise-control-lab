#!/usr/bin/env bash
# Take one log dir away from Kafka, the way a failing disk does.
#
#   ./faildisk.sh <broker> <disk>   e.g. ./faildisk.sh 3 d4
#   ./faildisk.sh status            what is failed right now, in Kafka's and CC's view
#   ./faildisk.sh restore           give every failed disk back and restart those brokers
#
# How: the log dirs are host bind mounts, so `chmod 000` on the host takes the
# directory away from the broker inside the container -- Docker Desktop maps the
# container's root to the host user, so the host's permission bits are what the
# broker actually gets. Kafka then hits an IOException on its next write there
# (it checkpoints every log dir every log.flush.offset.checkpoint.interval.ms,
# 60 s by default, and sooner if a partition on that disk takes a produce),
# routes it through LogDirFailureChannel, marks the dir offline and tells the
# controller. That is the real failure path, not a simulation of the symptoms:
# kafka-log-dirs reports KAFKA_STORAGE_ERROR and the replicas there go offline.
#
# Kafka never brings a failed log dir back on its own, so `restore` chmods the
# directory back AND restarts the broker. The data under it is untouched
# throughout -- this is a permission change, not a wipe.
. "$(dirname "$0")/lib.sh"
need_docker

MARK="$LAB/.failed-disks"

kafka_view() {
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 > "$LAB/reassign/logdirs.json"
  python3 - "$LAB/reassign/logdirs.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
bad = 0
for b in sorted(d["brokers"], key=lambda x: x["broker"]):
    for ld in sorted(b["logDirs"], key=lambda x: x["logDir"]):
        err = ld.get("error")
        live = [p for p in ld["partitions"] if not p.get("isFuture")]
        if err:
            bad += 1
            print(f"    broker {b['broker']} {ld['logDir']:<22} {err}  ({len(live)} replicas)")
print(f"    failed log dirs: {bad}")
PY
}

cc_view() {
  curl -s -m 20 "$CC/kafka_cluster_state?json=true" -o /tmp/cclab-kcs.json 2>/dev/null || {
    echo "    (Cruise Control not answering on $CC)"; return 0; }
  python3 - /tmp/cclab-kcs.json <<'PY'
import json, sys
ks = json.load(open(sys.argv[1])).get("KafkaBrokerState", {})
print("    offline log dirs:", ks.get("OfflineLogDirsByBrokerId"))
print("    offline replicas:", ks.get("OfflineReplicaCountByBrokerId"))
PY
}

case "${1:-status}" in

status)
  hr; echo "Kafka's view"; kafka_view
  hr; echo "Cruise Control's view"; cc_view
  hr
  if [ -s "$MARK" ]; then echo "failed by this script:"; sed 's/^/    /' "$MARK"
  else echo "nothing failed by this script"; fi
  ;;

restore)
  [ -s "$MARK" ] || { echo "nothing to restore."; exit 0; }
  brokers=""
  while read -r b d; do
    chmod 755 "$LAB/b$b/$d" && echo "  b$b/$d is readable again"
    case " $brokers " in *" $b "*) ;; *) brokers="$brokers $b" ;; esac
  done < "$MARK"
  # A failed log dir stays offline for the life of the broker: Kafka only
  # re-scans its log dirs during startup.
  for b in $brokers; do
    echo "  restarting kafka$b (the only way a failed log dir comes back)"
    docker compose restart "kafka$b" >/dev/null 2>&1 || true
  done
  wait_for_brokers >/dev/null || exit 1
  : > "$MARK"
  hr; echo "Kafka's view after restore"; kafka_view
  hr; echo "if replicas moved while the disk was offline:  ./topics.sh --no-prefill"
  ;;

[1-9]*)
  B="$1"; D="${2:-}"
  [ -n "$D" ] || { echo "usage: ./faildisk.sh <broker> <disk>   e.g. ./faildisk.sh 3 d4"; exit 1; }
  DIR="$LAB/b$B/$D"
  [ -d "$DIR" ] || { echo "no such log dir: $DIR"; exit 1; }
  hr
  echo "failing broker $B $D  ($(ls "$DIR" | wc -l | tr -d ' ') entries on it)"
  python3 - "$LAB/reassign/logdirs.json" "$B" "/var/lib/kafka/$D" <<'PY' 2>/dev/null || true
import json, sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    sys.exit()
for b in d["brokers"]:
    if b["broker"] == int(sys.argv[2]):
        for ld in b["logDirs"]:
            if ld["logDir"] == sys.argv[3]:
                live = [p["partition"] for p in ld["partitions"] if not p.get("isFuture")]
                print(f"  replicas that will go offline ({len(live)}): {', '.join(live)}")
PY
  chmod 000 "$DIR"
  printf '%s %s\n' "$B" "$D" >> "$MARK"
  echo "  chmod 000 applied; waiting for Kafka to notice (checkpoint write, <=90s)"
  printf '  '
  for i in $(seq 1 30); do
    K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 > "$LAB/reassign/logdirs.json"
    if python3 - "$LAB/reassign/logdirs.json" "$B" "/var/lib/kafka/$D" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
for b in d["brokers"]:
    if b["broker"] == int(sys.argv[2]):
        for ld in b["logDirs"]:
            if ld["logDir"] == sys.argv[3] and ld.get("error"):
                sys.exit(0)
sys.exit(1)
PY
    then echo " noticed."; break; fi
    printf .; sleep 3
  done
  hr; echo "Kafka's view"; kafka_view
  hr; echo "Cruise Control's view"; cc_view
  hr
  echo "the disk is offline for the life of this broker. Undo with ./faildisk.sh restore"
  ;;

*) sed -n '3,6p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
