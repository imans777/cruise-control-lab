#!/usr/bin/env bash
# PR #38 "Limit concurrent partition movements per logdir" -- the scenarios, numbered.
#   ./pr38/run.sh            list them
#   ./pr38/run.sh prep       create the scratch topic lab-pr38-x (once)
#   ./pr38/run.sh 1 | 2      run one (each switches :9090 to its cell)
#   ./pr38/run.sh cleanup    delete the scratch topic
. "$(dirname "$0")/../lib.sh"
PRN=38; . "$LAB/prkit.sh"
SCR="python3 $PD/scratch.py"
EXCL='excluded_topics=%5E%28big%7Chot%7Cidle%29%24'
TC() { echo "topic_configuration?topic=lab-pr38-x&replication_factor=3&goals=RackAwareGoal&skip_hard_goal_check=true&$EXCL&json=true${1:+&$1}"; }
need() {
  [ "$(cell)" = "$1" ] && return 0
  ./pr38/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER|per.logdir' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
ready() { wait_model_ready $((NPARTS + 8)) 600 >/dev/null || { echo "  FATAL: model not ready"; exit 1; }; }
o() { mkdir -p "$D/$(cell)"; echo "$D/$(cell)/$1.json"; }
preflight() {
  local code i
  for i in $(seq 1 20); do code=$(fetch "$(o pre)" "$(TC "dryrun=true&verbose=true")"); [ "$code" = 200 ] && break; sleep 15; done
  python3 - "$(o pre)" <<'PY'
import json, sys
ps = json.load(open(sys.argv[1])).get("proposals", [])
ok = len(ps) == 8 and all(p["topicPartition"]["topic"] == "lab-pr38-x" and len(p["newReplicas"]) == 3 for p in ps)
print(f"    preflight: {len(ps)} proposals, RF1 -> RF3 {'OK' if ok else 'UNEXPECTED'}")
sys.exit(0 if ok else 1)
PY
}
scenario() {  # scenario <n> <cell> <title>
  local n="$1" c="$2"; shift 2
  hr; echo "[$c] PR #38 scenario $n  $*"; hr
  need "$c"; ready; preflight || exit 1
  local off; off=$(log_offset)
  python3 pr38/watch.py --tag "s$n-$c" > "$D/watch-s$n-$c.txt" 2>&1 &
  local w=$!; sleep 3
  local res; res=$(execute_once "$(o "s$n")" "$(TC "dryrun=false&replication_throttle=8388608")")
  echo "  POST once: HTTP ${res%% *} uuid ${res##* }"
  wait $w || true
  cat "$D/watch-s$n-$c.txt"
  echo "  from Cruise Control's log:"
  log_since "$off" | grep -aE 'Starting [0-9]+ inter-broker|waits for a logdir|was created on its destination broker before|Failed to set the logdir|Inter-broker partition movements (finished|stopped)' \
    | short | cut -c1-230 | sed 's/^/    /' | head -14 || true
  echo "    waits logged: $(log_since "$off" | grep -ac 'waits for a logdir' || true)"
  $SCR rf1 >/dev/null; sleep 10
}
case "${1:-}" in
  prep)    $SCR create ;;
  cleanup) $SCR delete ;;
  1) scenario 1 off "RF1 -> RF3 of 8 partitions, 8 MB/s, limit OFF: Kafka picks the logdirs" ;;
  2) scenario 2 on  "the same with num.concurrent.partition.movements.per.logdir=1" ;;
  "")
    hr; echo "PR #38  Limit concurrent partition movements per logdir        :9090 = $(cell)"; hr
    cat <<'TXT'
  prep     create lab-pr38-x: 8 partitions RF1 on broker 1, two per logdir, ~30 MB each      ~2 min
  1        RF1 -> RF3 at 8 MB/s, limit OFF (cell off): >1 movement on a logdir expected       ~3 min  EXECUTES
  2        the same, limit 1 (cell on): at most 1 movement on every logdir                   ~3 min  EXECUTES
  cleanup  delete lab-pr38-x
TXT
    hr ;;
  *) echo "no such scenario: $1"; exit 1 ;;
esac
