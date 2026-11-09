#!/usr/bin/env bash
# PR #20 "Balance brokers and their disks in a single rebalance"
#   https://github.com/imans777/cruise-control/pull/20      v2 = branch pr20-fixes (rebased + review fixes, $BUILDS_DIR/cc-pr20-v2),
#   pr = b32d49d5 (the PR before the fixes), base b2bea48e
#
#   ./pr20/run.sh          the scenarios, numbered
#   ./pr20/run.sh N        scenario N on each side it compares (SIDES="v2" for one side)
#   ./pr20/run.sh all      prep, every scenario in cell order (S1 last), reset
#   ./pr20/run.sh prep     pads (d1 = Kafka's default dir everywhere) + a displacement onto one broker
#   ./pr20/run.sh reset    pads deleted, back to START
#
# goals= (or default.goals) may now END with intra-broker goals: the request builds a disk-aware model,
# the inter-broker goals run first and the intra-broker goals then balance the disks on the same model,
# and ONE execution runs brokers, then disks, then leaders. A replica moved to another broker is
# created directly in the dir the plan chose (alterReplicaLogDirs before the reassignment). Base: the
# intra goals in such a list are silent no-ops.
# The lab trick that makes "planned dir" observable: pads make d1 the dir with the fewest logs on every
# broker, i.e. Kafka's own default -- and d1 holds `big`, so a plan never chooses it. A moved replica on
# d1 = Kafka chose; elsewhere = the PR's request was honoured.
. "$(dirname "$0")/../lib.sh"
PRN=20; . "$LAB/prkit.sh"
G=com.linkedin.kafka.cruisecontrol.analyzer.goals
INTER="RackAwareGoal,ReplicaCapacityGoal,DiskCapacityGoal,NetworkInboundCapacityGoal,NetworkOutboundCapacityGoal,CpuCapacityGoal,ReplicaDistributionGoal,DiskUsageDistributionGoal,LeaderReplicaDistributionGoal"
INTRA="IntraBrokerDiskCapacityGoal,IntraBrokerDiskUsageDistributionGoal"
EXCL='excluded_topics=__.%2A%7Clab-pr20-pad%7Clab-pr30.%2A'   # lab-pr30-*: another playground's scratch topics
need() {
  [ "$(cell)" = "$1-$2" ] && return 0
  ./pr20/cc.sh "$1" "$2" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1-$2" ] || { echo "  FATAL: :9090 is not '$1-$2'"; exit 1; }
}
side() { cell | cut -d- -f1; }
o() { mkdir -p "$D/$(cell)"; echo "$D/$(cell)/$1.json"; }
ready20() { wait_model_ready $((NPARTS + $(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic lab-pr20-pad 2>/dev/null | grep -c 'Partition:' || true))) 900 >/dev/null || exit 1; modelok; }
summ() {  # summ <tag> -- status, counts, statuses, DiskState presence
  python3 - "$(o "$1")" "$1" <<'PY'
import json, sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    print(f"  {sys.argv[2]:22} not JSON: {open(sys.argv[1]).read()[:160]}"); sys.exit()
if "errorMessage" in d:
    print(f"  {sys.argv[2]:22} ERROR {d['errorMessage'].splitlines()[0][:230]}"); sys.exit()
s = d["summary"]
ds = any(b.get("DiskState") for b in d.get("loadAfterOptimization", {}).get("brokers", []))
st = {g["goal"].replace("Goal", ""): g["status"] for g in d.get("goalSummary", []) if "Intra" in g["goal"] or g["status"] != "NO-ACTION"}
print(f"  {sys.argv[2]:22} inter {s['numReplicaMovements']} ({s['dataToMoveMB']} MB), intra {s['numIntraBrokerReplicaMovements']} ({s['intraBrokerDataToMoveMB']} MB), leaders {s['numLeaderMovements']}, DiskState {'yes' if ds else 'no'}; {st}")
PY
}
ask() { local code; if [ "$2" = GET ]; then code=$(get "$(o "$1")" "$3"); else code=$(fetch "$(o "$1")" "$3"); fi; echo -n "  HTTP $code"; summ "$1"; }
header() { hr; echo "[$(cell)] PR #20 scenario $1"; hr; }

s1() {
  header "1  Kafka-only control: does 3.7.2 KRaft JBOD create a new replica in a dir recorded BEFORE the reassignment?"
  python3 pr20/pads.py status
  # the broker missing the most hot partitions, and three hot partitions it lacks
  local plan; plan=$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic hot 2>/dev/null | python3 -c 'import re,sys
rows=[(int(m.group(1)),int(m.group(2)),[int(x) for x in m.group(3).split(",")]) for m in (re.search(r"Partition: (\d+)\s+Leader: (\d+)\s+Replicas: (\S+)",l) for l in sys.stdin) if m]
miss={b:[r for r in rows if b not in r[2]] for b in (1,2,3)}
t=max(miss,key=lambda b:len(miss[b]))
print(t, " ".join("%d:%d" % (p,l) for p,l,_ in miss[t][:3]))')
  local T=${plan%% *}; echo "  target broker $T; partitions: ${plan#* }"
  local pl; for pl in ${plan#* }; do
    local p=${pl%%:*} l=${pl##*:}
    "$JAVA" -cp '$BUILDS_DIR/cc-pr20/cruise-control/build/dependant-libs/*' pr20/PreDir.java \
      localhost:19092,localhost:19093,localhost:19094 hot "$p" "$l,$T" "$T:/var/lib/kafka/d2" 2>&1 | { grep -v SLF4J || true; }
  done
}
s2() {
  header "2  the goal-ORDER guard and request validation around mixed goal lists"
  ready20
  ask s2a POST "rebalance?dryrun=true&json=true&skip_hard_goal_check=true&goals=IntraBrokerDiskCapacityGoal,RackAwareGoal"
  ask s2b GET "proposals?json=true&goals=IntraBrokerDiskUsageDistributionGoal,ReplicaDistributionGoal&$EXCL"
  [ -z "$(reassignments | grep ': replicas:' || true)" ] || { echo "  FATAL: reassignment in flight"; return 1; }
  local r; r=$(execute_once "$(o s2c)" "rebalance?dryrun=false&json=true&goals=IntraBrokerDiskCapacityGoal,RackAwareGoal,ReplicaCapacityGoal,DiskCapacityGoal,NetworkInboundCapacityGoal,NetworkOutboundCapacityGoal,CpuCapacityGoal")
  echo -n "  s2c dryrun=false HTTP ${r%% *}"; summ s2c; sleep 3; echo "    executor after: $(exec_state)"
  ask s2d POST "rebalance?dryrun=true&json=true&rebalance_disk=true&goals=ReplicaDistributionGoal"
  ask s2e POST "rebalance?dryrun=true&json=true&goals=$INTRA"
}
s3() {
  header "3  a MIXED goal list: one plan with inter- AND intra-broker moves"
  ready20
  local r; for r in 1 2; do
    ask "s3a-$r" POST "rebalance?dryrun=true&json=true&verbose=true&skip_hard_goal_check=true&goals=$INTER,$INTRA&$EXCL"
    ask "s3b-$r" GET "proposals?json=true&verbose=true&goals=$INTER,$INTRA&$EXCL"
  done
  ask s3c GET "proposals?json=true&verbose=true&goals=$INTER,IntraBrokerDiskCapacityGoal&$EXCL"
  python3 - "$(o s3a-1)" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
if "loadAfterOptimization" not in d: sys.exit()
for b in d["loadAfterOptimization"]["brokers"]:
    ds = b.get("DiskState") or {}
    if ds:
        n = sum(v.get("NumReplicas", 0) for v in ds.values())
        print(f"    b{b['Broker']} bookkeeping: sum(DiskState.NumReplicas)={n} vs Replicas={b['Replicas']} -> {'ok' if n == b['Replicas'] else 'MISMATCH'}")
PY
}
s4() {
  header "4  equivalences: the inter half unchanged; goals=<intra> == rebalance_disk=true; the cache path; remove_disks"
  ready20
  ask s4a-inter GET "proposals?json=true&verbose=true&goals=$INTER&$EXCL"
  ask s4a-mixed GET "proposals?json=true&verbose=true&goals=$INTER,$INTRA&$EXCL"
  python3 - "$(o s4a-inter)" "$(o s4a-mixed)" <<'PY'
import json, sys
def inter(f):
    d = json.load(open(f)); return {(p["topicPartition"]["topic"], p["topicPartition"]["partition"]): tuple(sorted(p["newReplicas"]))
                                     for p in d.get("proposals", []) if sorted(p["oldReplicas"]) != sorted(p["newReplicas"])}
a, b = inter(sys.argv[1]), inter(sys.argv[2])
print(f"    broker-level moves: inter-only {len(a)}, mixed {len(b)}, identical: {a == b}")
PY
  ask s4b-goals GET "proposals?json=true&verbose=true&goals=$INTRA&$EXCL"
  ask s4b-rebdisk GET "proposals?json=true&verbose=true&rebalance_disk=true&$EXCL"
  ask s4c-plain GET "proposals?json=true"
  ask s4d-removedisks POST "remove_disks?dryrun=true&json=true&brokerid_and_logdirs=1-/var/lib/kafka/d4"
}
s5() {
  header "5  destination_broker_ids scopes the inter-broker half -- does it scope the disk half?"
  ready20
  local R=2
  ask s5a POST "rebalance?dryrun=true&json=true&verbose=true&skip_hard_goal_check=true&goals=$INTER,$INTRA&$EXCL&destination_broker_ids=$R"
  ask s5b POST "rebalance?dryrun=true&json=true&verbose=true&rebalance_disk=true&$EXCL&destination_broker_ids=$R"
  python3 - "$(o s5a)" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
if "loadBeforeOptimization" not in d: sys.exit()
bef = {b["Broker"]: b.get("DiskState") for b in d["loadBeforeOptimization"]["brokers"]}
for b in d["loadAfterOptimization"]["brokers"]:
    print(f"    b{b['Broker']} disk layout changed: {bef.get(b['Broker']) != b.get('DiskState')}")
PY
}
s6() {
  header "6  ONE execution: brokers, then disks, then leaders; moved replicas created in the PLANNED dir, never on d1"
  ready20
  [ -z "$(reassignments | grep ': replicas:' || true)" ] && [ -z "$(futures)" ] || { echo "  FATAL: something in flight"; return 1; }
  local snap="$D/$(cell)-s6-before.json"; K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 > "$snap"
  local off; off=$(log_offset); local noff; noff=$(wc -c < "$LAB/logs/netclient.log" 2>/dev/null | tr -d " " || echo 0)
  echo "  executing the mixed plan once (C=1 inter, 1 intra)"
  local r; r=$(execute_once "$(o s6)" "rebalance?dryrun=false&json=true&verbose=true&skip_hard_goal_check=true&goals=$INTER,$INTRA&$EXCL&concurrent_partition_movements_per_broker=1&concurrent_intra_broker_partition_movements=1")
  echo -n "  HTTP ${r%% *}"; summ s6
  local i; for i in $(seq 1 180); do st=$(exec_state); [ "$st" = NO_TASK_IN_PROGRESS ] && break; [ $((i % 6)) = 1 ] && echo "    $(date +%T) $st futures=$(futures | wc -l | tr -d ' ') $(phases)"; sleep 5; done
  for i in $(seq 1 60); do [ -z "$(futures)" ] && break; sleep 5; done
  log_since "$off" | grep -aE 'Starting [0-9]+ (inter|intra)-broker|Starting [0-9]+ leadership|movements finished|Failed to set the logdir' | short | sed 's/^/    /' | head -10 || true
  echo "  ALTER_REPLICA_LOG_DIRS requests sent: $(tail -c "+$((noff + 1))" "$LAB/logs/netclient.log" 2>/dev/null | grep -c ALTER_REPLICA_LOG_DIRS || true)"
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 > "$D/$(cell)-s6-after.json"
  tail -c "+$((noff + 1))" "$LAB/logs/netclient.log" 2>/dev/null > "$D/$(cell)-s6-netclient.log" || true
  python3 - "$snap" "$D/$(cell)-s6-after.json" "$D/$(cell)-s6-netclient.log" <<'PY'
import json, sys
def where(f):
    d = json.load(open(f)); w = {}
    for b in d["brokers"]:
        for l in b["logDirs"]:
            for p in l["partitions"]:
                if not p["isFuture"]:
                    w[(p["partition"], b["broker"])] = l["logDir"].rsplit("/", 1)[1]
    return w
a, b = where(sys.argv[1]), where(sys.argv[2])
moved = {k: v for k, v in b.items() if k not in a}                       # replicas new on a broker
intra = {k: (a[k], v) for k, v in b.items() if k in a and a[k] != v}       # same broker, other dir
d1 = [k for k, v in moved.items() if v == "d1"]
print(f"    replicas created on a NEW broker: {len(moved)}; on d1 (Kafka's default dir): {len(d1)} {sorted(d1)[:6]}")
print(f"    placement of the new ones: { {f'{p}@b{br}': v for (p, br), v in sorted(moved.items())} }")
print(f"    intra-broker moves: {len(intra)}")
# The dir the executor ASKED for (first ALTER_REPLICA_LOG_DIRS per replica). A plan may itself pick d1 -- e.g. when its
# disk goals empty d1 of big and pull the immigrants in -- so "on d1" alone does not mean Kafka chose (2026-10-29).
import re
req = {}
for l in open(sys.argv[3], errors="replace"):
    m = re.search(r"Sending ALTER_REPLICA_LOG_DIRS .* to node (\d+): AlterReplicaLogDirsRequestData\(dirs=\[(.*)\]\)", l)
    if not m:
        continue
    for dd in re.finditer(r"AlterReplicaLogDir\(path='([^']+)', topics=\[(.*?)\]\)(?:, |$)", m.group(2)):
        for t in re.finditer(r"name='([^']+)', partitions=\[([0-9, ]*)\]", dd.group(2)):
            for p in t.group(2).split(","):
                if p.strip():
                    req.setdefault((f"{t.group(1)}-{int(p)}", int(m.group(1))), dd.group(1).rsplit("/", 1)[1])
ok = [k for k, v in moved.items() if req.get(k) == v]
print(f"    new replicas in the dir the executor requested: {len(ok)}/{len(moved)} "
      f"{ {f'{p}@b{br}': (req.get((p, br)), v) for (p, br), v in sorted(moved.items()) if req.get((p, br)) != v} }")
PY
  ask s6-followup-disk GET "proposals?json=true&verbose=true&rebalance_disk=true&$EXCL"
}
s8() {
  header "8  best effort under a REAL broker rejection: the plan's dir does not exist (phantom d5) -- PR only"
  [ "$(side)" = pr ] || { echo "  PR only"; return 0; }
  ready20
  ask s8a GET "proposals?json=true&verbose=true&goals=$INTER,IntraBrokerDiskCapacityGoal&$EXCL"
  local off; off=$(log_offset)
  local r; r=$(execute_once "$(o s8b)" "rebalance?dryrun=false&json=true&verbose=true&skip_hard_goal_check=true&goals=$INTER,IntraBrokerDiskCapacityGoal&$EXCL&concurrent_partition_movements_per_broker=1")
  echo "  POST once: HTTP ${r%% *}"; local secs; secs=$(wait_idle 600) && echo "  idle after ${secs}s"
  echo "  'Failed to set the logdir' WARNs: $(log_since "$off" | grep -ac 'Failed to set the logdir' || true)"
  log_since "$off" | grep -a 'Failed to set the logdir' | short | head -2 | cut -c1-220 | sed 's/^/    /' || true
  echo "  dirs of the moved replicas: $(ls -d "$LAB"/b*/d*/hot-* 2>/dev/null | sed "s|$LAB/||" | awk -F/ '{print $2}' | sort | uniq -c | tr '\n' ' ')"
}
s9() {
  header "9  default.goals carrying the intra goals: no-goals requests go disk-aware and bypass the cache"
  ready20
  local i; for i in 1 2; do ask "s9a-$i" GET "proposals?json=true&verbose=true"; done
  ask s9b POST "rebalance?dryrun=true&json=true&verbose=true"
  ask s9d POST "topic_configuration?topic=idle&replication_factor=3&dryrun=true&json=true&verbose=true"
}
s10() {
  header "10 NON-JBOD capacity (scalar DISK) + intra goals: a silent no-op becomes a hard 500"
  wait_model_ready "$NPARTS" 600 >/dev/null || true
  ask s10a POST "rebalance?dryrun=true&json=true&skip_hard_goal_check=true&goals=RackAwareGoal,ReplicaCapacityGoal,DiskCapacityGoal,NetworkInboundCapacityGoal,NetworkOutboundCapacityGoal,CpuCapacityGoal,IntraBrokerDiskCapacityGoal"
  ask s10b POST "rebalance?dryrun=true&json=true&skip_hard_goal_check=true&goals=RackAwareGoal,ReplicaCapacityGoal,DiskCapacityGoal,NetworkInboundCapacityGoal,NetworkOutboundCapacityGoal,CpuCapacityGoal"
  ask s10c POST "rebalance?dryrun=true&json=true&rebalance_disk=true"
  ask s10d GET "proposals?json=true"
}
# The executor state's executionPhases (v2 only), one line: "INTER_BROKER_REPLICA_ACTION FINISHED 3/3 | INTRA... PENDING 0/6".
phases() {
  { curl -sS -m 5 "$CC/state?substates=executor&json=true" 2>/dev/null || true; } | python3 -c 'import json,sys
try: p=json.load(sys.stdin)["ExecutorState"].get("executionPhases")
except Exception: p=None
print("phases: " + " | ".join("%s %s %d/%d" % (x["phase"].split("_")[0], x["status"], x["numFinishedMovements"], x["numTotalMovements"]) for x in p) if p else "")'
}
s11() {
  local repo; case "$1" in v2) repo=$BUILDS_DIR/cc-pr20-v2 ;; pr) repo=$BUILDS_DIR/cc-pr20 ;; *) echo "  v2 | pr only"; return 0 ;; esac
  hr; echo "[$1 $(git -C "$repo" rev-parse --short=8 HEAD)] PR #20 scenario 11  a planned dir for a replica that ALREADY exists (stale plan): an untracked log-dir move?"; hr
  # idle-2 lives on b3:d3 at START; the call asks for d4. GuardCheck undoes any move it causes.
  "$JAVA" -cp "$repo/cruise-control/build/libs/*:$repo/cruise-control/build/dependant-libs/*" \
    pr20/GuardCheck.java localhost:19092,localhost:19093,localhost:19094 "$LAB/cc/cruisecontrol-lab.properties" idle 2 3 /var/lib/kafka/d4 2>&1 \
    | { grep -v 'SLF4J\|^WARNING\|log4j' || true; }
}
s13() {
  header "13 the transient over-full disk: b3:d1 (1700 MB declared, 1663 MB of big) gets a pinned hot immigrant before its big replicas leave -- EXECUTES"
  case "$(cell)" in *-tight) ;; *) echo "  needs the tight cell"; return 1 ;; esac
  ready20
  [ -z "$(reassignments | grep ': replicas:' || true)" ] && [ -z "$(futures)" ] || { echo "  FATAL: something in flight"; return 1; }
  ask s13-dry POST "rebalance?dryrun=true&json=true&verbose=true&skip_hard_goal_check=true&goals=$INTER,$INTRA&$EXCL"
  python3 pr20/diskplan.py "$(o s13-dry)" 3
  local repo stop; repo=$(awk -F'\t' '$1=="repo"{print $2}' "$STAMP"); stop="$D/$(cell)-s13.stop"; rm -f "$stop"
  "$JAVA" -cp "$repo/cruise-control/build/dependant-libs/*" \
    pr20/LogdirWatch.java localhost:19092,localhost:19093,localhost:19094 3 /var/lib/kafka/d1 "$stop" > "$D/$(cell)-s13-watch.txt" 2>/dev/null &
  local wpid=$!
  local off; off=$(log_offset)
  echo "  executing the mixed plan once; Kafka-reported bytes of b3:d1 sampled every 0.5 s"
  local r; r=$(execute_once "$(o s13)" "rebalance?dryrun=false&json=true&verbose=true&skip_hard_goal_check=true&goals=$INTER,$INTRA&$EXCL")
  echo -n "  HTTP ${r%% *}"; summ s13
  local i st; for i in $(seq 1 360); do st=$(exec_state); [ "$st" = NO_TASK_IN_PROGRESS ] && break; [ $((i % 3)) = 1 ] && echo "    $(date +%T) $st $(phases)"; sleep 5; done
  for i in $(seq 1 60); do [ -z "$(futures)" ] && break; sleep 5; done
  touch "$stop"; wait "$wpid" 2>/dev/null || true
  echo "  b3:d1 as Kafka reports it (declared capacity 1700 MB):"; sed 's/^/    /' "$D/$(cell)-s13-watch.txt"
  log_since "$off" | grep -aE 'Starting [0-9]+ (inter|intra)-broker|Starting [0-9]+ leadership|waits for space|wait for space|Moving replicas off|Moved [0-9]+ replicas off|Resuming|movements finished|got exception' | short | cut -c1-230 | sed 's/^/    /' | head -20 || true
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe --broker-list 3 2>/dev/null | tail -1 | python3 -c 'import json,sys
d=json.load(sys.stdin)
for b in d["brokers"]:
  for l in sorted(b["logDirs"], key=lambda l:l["logDir"]):
    print("    after: b3 %s %5.0f MB  %s" % (l["logDir"].rsplit("/",1)[1], sum(p["size"] for p in l["partitions"])/1048576,
          " ".join(p["partition"] for p in l["partitions"] if p["partition"].split("-")[0] in ("big","hot"))))'
}
prep() {
  hr; echo "prep: pads (d1 = Kafka's default dir) and a displacement"
  python3 pr20/pads.py create 3
  [ "$(throttles --json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(len(d["brokers"])+len([t for t in d["topics"] if not t.startswith("lab-pr30-")]))')" = 0 ] || { echo "  FATAL: throttles set"; exit 1; }
  python3 pr29/displace.py hot:3 | tail -1 | sed 's/^/  /'
}
reset20() { hr; echo "reset"; python3 pr20/pads.py delete; reset_lab; }
run_one() {
  local n="$1" sd v=plain sides="v2 base"
  case "$n" in 8) v=phantom ;; 9) v=defaultgoals ;; 10) v=scalar ;; 11) sides="v2 pr" ;; 13) v=tight; sides="v2 pr" ;; esac
  for sd in ${SIDES:-$sides}; do
    [ "$n" = 8 ] && [ "$sd" = base ] && continue
    if [ "$n" = 11 ]; then s11 "$sd"; continue; fi   # calls the build's jar directly, no Cruise Control needed
    if [ "$n" = 13 ] && [ "$sd" != "$(echo ${SIDES:-$sides} | cut -d' ' -f1)" ]; then   # each side needs the START layout + prep again
      reset_lab; python3 pr20/pads.py create 3; python3 pr29/displace.py hot:3 >/dev/null
    fi
    need "$sd" "$v"; "s$n"
  done
}
usage() {
  cat <<TXT
PR #20 -- brokers and disks in ONE rebalance   (v2 = pr20-fixes, pr = b32d49d5 before the fixes, base b2bea48e)
  :9090 is serving: $(cell)     switch: ./pr20/cc.sh v2|pr|base plain|phantom|defaultgoals|scalar|tight
  Each scenario runs on v2, then on the base (11, 13: v2, then pr; SIDES="v2" for one). Needs ./pr20/run.sh prep once.

   1  Kafka-only control: a new replica honours a dir recorded before the reassignment  ~3 min
   2  the goal-order guard; validation around mixed lists                               ~3 min/side
   3  a mixed list gives inter AND intra moves (base: intra goals are no-ops)           ~4 min/side
   4  equivalences: inter half unchanged; goals=<intra> == rebalance_disk; cache path   ~4 min/side
   5  destination_broker_ids scopes brokers, not disks                                  ~2 min/side
   6  ONE execution; moved replicas land in the planned dir, never d1                   ~15 min/side EXECUTES
   8  phantom d5: the broker rejects the dir, the move still happens (PR only)          ~8 min       EXECUTES
   9  default.goals with intra goals: disk-aware, cache bypassed                        ~6 min/side
  10  non-JBOD capacity + intra goals: no-op becomes 500                                ~4 min/side
  11  stale plan: a planned dir for a replica that already exists (v2 skips it; pr moves it)  ~1 min    INTRUSIVE (undone)
  13  over-full disk: b3:d1 must lose its big replicas before a hot immigrant lands there   ~20 min/side EXECUTES (v2, then pr)
  ./pr20/run.sh N | all | prep | reset
TXT
}
case "${1:-}" in
  [1-9]|10|11|13) run_one "$1" ;;
  all) prep
       need pr plain;   for n in 2 3 4 5 6; do "s$n" || echo "  scenario $n FAILED"; done; reset_lab; python3 pr20/pads.py create 3; python3 pr29/displace.py hot:3 >/dev/null
       need base plain; for n in 2 3 4 5 6; do "s$n" || echo "  scenario $n FAILED"; done; reset_lab; python3 pr20/pads.py create 3; python3 pr29/displace.py hot:3 >/dev/null
       need pr phantom; s8; reset_lab
       need pr defaultgoals; s9; need base defaultgoals; s9
       need base scalar; s10; need pr scalar; s10
       python3 pr20/pads.py create 3; s1     # last: its moves would undo the displacement S2-S6 need
       reset20 ;;
  finish)   # 2026-10-26: S8 on phantom, the PR plain S3-S6 redo with a fresh displacement, S9, S10, reset
       need pr phantom; s8; reset_lab
       python3 pr20/pads.py create 3; python3 pr29/displace.py hot:3 | tail -1
       need pr plain; for n in 3 4 5 6; do "s$n" || echo "  scenario $n FAILED"; done; reset_lab
       need pr defaultgoals; s9; need base defaultgoals; s9
       need base scalar; s10; need pr scalar; s10
       reset20 ;;
  resume)   # everything in `all` after prep and s1 (2026-10-26: `all` stopped at modelcheck's zero-size pads)
       need pr plain;   for n in 2 3 4 5 6; do "s$n" || echo "  scenario $n FAILED"; done; reset_lab; python3 pr20/pads.py create 3; python3 pr29/displace.py hot:3 >/dev/null
       need base plain; for n in 2 3 4 5 6; do "s$n" || echo "  scenario $n FAILED"; done; reset_lab; python3 pr20/pads.py create 3; python3 pr29/displace.py hot:3 >/dev/null
       need pr phantom; s8; reset_lab
       need pr defaultgoals; s9; need base defaultgoals; s9
       need base scalar; s10; need pr scalar; s10
       reset20 ;;
  prep) prep ;;
  reset) reset20 ;;
  *) usage ;;
esac
