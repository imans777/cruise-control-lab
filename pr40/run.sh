#!/usr/bin/env bash
# PR #40 "Place the replicas of removed disks with the intra-broker goals" -- the scenarios, numbered.
#   ./pr40/run.sh          list them
#   ./pr40/run.sh N        run one
. "$(dirname "$0")/../lib.sh"
PRN=40; . "$LAB/prkit.sh"
need() {  # need <cell>: put it on :9090 if it is not, and wait for all 5 windows (remove_disks on pr needs them)
  [ "$(cell)" = "$1" ] || ./pr40/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
  warm; local i w
  for i in $(seq 1 60); do
    w=$(curl -sS "$CC/state?substates=monitor&json=true" | python3 -c 'import json,sys; print(json.load(sys.stdin)["MonitorState"]["numMonitoredWindows"])')
    # numMonitoredWindows counts invalid windows too; the 5 VALID ones remove_disks needs come one full span later
    # (5 x partition.metrics.window.ms = 100 s here). Without this the first remove_disks after a restart is a 500.
    [ "$w" -ge 5 ] && { sleep "${PR40_SETTLE:-120}"; return 0; }; sleep 10
  done
  echo "  FATAL: still $w windows"; exit 1
}
dry() {  # dry <tag> <broker> <logdir>
  local code; code=$(fetch "$D/dry/$1-$(cell).json" "remove_disks?brokerid_and_logdirs=$2-$3&dryrun=true&verbose=true&json=true")
  echo "  remove_disks $2-$3 dry run on '$(cell)': HTTP $code"
  python3 pr40/plan.py "$D/dry/$1-$(cell).json" "$2" "$3"
}
execute() {  # execute <tag> <query>: ONE POST, then wait for the executor
  local res; res=$(execute_once "$D/exec/$1.json" "$2")
  echo "  POST once: HTTP ${res%% *} uuid ${res##* }"
  echo "  executor idle after $(wait_idle 900) s"
  # The windows that covered the moves are not all valid yet; remove_disks (pr) needs all 5 (see need()).
  sleep "${PR40_SETTLE:-120}"
}
case "${1:-}" in
  1|2) [ "$1" = 1 ] && set -- 1 2 /var/lib/kafka/d2 "remove broker 2's d2: the 6 hot replicas, ~9 MB/s of disk I/O" \
                    || set -- 2 1 /var/lib/kafka/d1 "remove broker 1's d1: the 3 big replicas, 1.7 GB, no I/O"
     for c in base pr; do
       hr; echo "[$c] $1  $4"; hr
       need $c; modelok; dry "s$1" "$2" "$3"
     done ;;
  3) hr; echo "[pr] 3  rebalance broker 2's disks for real, then remove the disk with no big replica (dry run): all goals met?"; hr
     need pr; modelok
     execute s3-rebalance "rebalance?rebalance_disk=true&destination_broker_ids=2&dryrun=false&verbose=true&json=true"
     python3 pr3/after_exec.py "$D/exec/s3-rebalance.json" | tail -3 | sed 's/^/  /' || true
     echo "  broker 2 now (kafka-log-dirs):"; python3 pr40/disks.py 2
     ld=$(python3 pr40/disks.py 2 --pick); echo "$ld" > "$D/s3-logdir"
     modelok; dry s3 2 "$ld" ;;
  4) hr; echo "[pr] 4  remove the disk of scenario 3 for real, and check it against kafka-log-dirs"; hr
     [ -s "$D/s3-logdir" ] || { echo "  run 3 first"; exit 1; }
     ld=$(cat "$D/s3-logdir"); need pr; modelok
     execute s4-remove "remove_disks?brokerid_and_logdirs=2-$ld&dryrun=false&verbose=true&json=true"
     python3 pr40/plan.py "$D/exec/s4-remove.json" 2 "$ld"
     echo "  did every replica land where the executed plan said?"; python3 pr3/after_exec.py "$D/exec/s4-remove.json" | tail -3 | sed 's/^/  /' || true
     echo "  broker 2 now (kafka-log-dirs):"; python3 pr40/disks.py 2 ;;
  5) reset_lab ;;
  "")
    hr; echo "PR #40  remove_disks placed by the intra-broker goals        :9090 = $(cell)"; hr
    cat <<'TXT'
  base = experiment-all 0f3cd2de (IntraBrokerDiskCapacityGoal alone), pr = ad9f60fc (+ #40)
  goals: Capacity, I/O, Usage; bands 1.4 (as on the remote cluster)
  1  hot disk       remove broker 2's d2 (6 hot replicas), dry run on base then pr      ~6 min
  2  big disk       remove broker 1's d1 (3 big replicas), dry run on base then pr      ~6 min
  3  balanced first rebalance broker 2's disks, then remove its disk without a big   ~3 min  EXECUTES
                    replica (dry run): with balanced disks left, every goal can be met
  4  remove it      the removal of 3 for real; checked against kafka-log-dirs           ~2 min  EXECUTES
  5  reset          back to the START layout (moves the replicas back)
TXT
    hr ;;
  *) echo "no such scenario: $1"; exit 1 ;;
esac
