#!/usr/bin/env bash
# Capture everything PR #3 changes about the rebalance_disk / remove_disks
# responses, plus the ground truth needed to check it, into pr3/runs/<label>/.
#
# Run from the lab root (it sources ../lib.sh, which cd's there).
#
#   BUILD=pr   ./pr3/run.sh capture pr      # against the cc-pr3 build
#   BUILD=base ./pr3/run.sh capture base    # against the cc-base build (PR #3's merge base)
#   ./pr3/run.sh verify pr
#   ./pr3/run.sh compare base pr
#
# Run ./pr3.sh capture against EACH build in turn, with the same cluster in
# between; the responses then differ only by the code under test. Start the two
# builds with:
#   REPO=$BUILDS_DIR/cc-pr3  OVERLAY=pr3/overlays/overlay-pr3.properties ./start-cc.sh
#   REPO=$BUILDS_DIR/cc-base OVERLAY=pr3/overlays/overlay-pr3.properties ./start-cc.sh
#
# Everything here is READ-ONLY on the cluster: every rebalance and remove_disks
# call passes dryrun=true. Nothing in this script executes a rebalance.
. "$(dirname "$0")/../lib.sh"
require_profile_built

CMD="${1:-}"; LABEL="${2:-}"
# Which disk remove_disks is asked about.
#
# d2, NOT the fullest disk d1, and the reason is a trap worth knowing: removing a
# disk means moving every replica off it, and
# topics.excluded.from.partition.movement=__.* makes the internal-topic replicas
# immovable. d1, d3 and d4 each hold a __consumer_offsets or __CruiseControlMetrics
# replica, so remove_disks on them fails in the capacity goal before producing any
# output at all:
#   [IntraBrokerDiskCapacityGoal] Utilization (5.82) for disk
#   Disk[logdir=/var/lib/kafka/d1,state=ALIVE,capacity=0.000000,replicaCount=1]
#   on broker 1 is above capacity limit.
# (capacity=0 is the mark-for-removal, replicaCount=1 the replica that cannot move.)
# On the `stacked` profile b1/d2 is the only disk holding lab topics only -- three
# `hot` followers, ~200 MB -- so it is the one that can actually be emptied.
export REMOVE_BROKER="${REMOVE_BROKER:-1}"
export REMOVE_DISK="${REMOVE_DISK:-/var/lib/kafka/d2}"
export BUILD="${BUILD:-?}"

# Poll an async endpoint until the real result arrives. Cruise Control answers the
# first call with "in progress" and a User-Task-ID; the same request carrying that
# header returns the result once it is ready.
#
# Terminal conditions are decided by the HTTP STATUS, not by grepping the body. The
# body test alone is wrong for the case this A/B is built on: the base build answers
# `remove_disks?...&verbose=true` with a PLAINTEXT 400
#   "Unrecognized endpoint parameters in REMOVE_DISKS POST request: [verbose]."
# which contains neither "summary" nor the JSON key "errorMessage", so a body-only
# loop retries it 40 times and the capture appears to hang for 200 s on exactly the
# response the test wants to record.
#   fetch <outfile> <method> <query...>
fetch() {
  local out="$1" method="$2"; shift 2
  local url="$CC/$1"; shift
  local hdr=/tmp/pr3.h id code i
  code=$(curl -sS -m 60 -D "$hdr" -o "$out" -w '%{http_code}' -X "$method" "$url") || return 1
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' "$hdr" | tr -d '\r')
  for i in $(seq 1 40); do
    # Any 4xx/5xx is final: Cruise Control does not retry its way out of a rejected
    # parameter or an optimization failure.
    [ "${code:-0}" -ge 400 ] && return 0
    grep -q 'in progress' "$out" || return 0
    sleep 5
    code=$(curl -sS -m 60 -o "$out" -w '%{http_code}' -X "$method" -H "User-Task-ID: $id" "$url") || return 1
  done
  return 0
}

# POST once, report the HTTP code, then poll the task to completion so that it frees
# its servlet slot (see the note on max.active.user.tasks in the remove_disks block).
drain() {
  local hdr=/tmp/pr3probe.h body=/tmp/pr3probe.out code id i
  code=$(curl -sS -m 60 -D "$hdr" -o "$body" -w '%{http_code}' -X POST "$CC/$1")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' "$hdr" | tr -d '\r')
  if [ -n "$id" ]; then
    for i in $(seq 1 24); do
      grep -q 'in progress' "$body" || break
      sleep 5
      curl -sS -m 60 -H "User-Task-ID: $id" -o "$body" -X POST "$CC/$1" >/dev/null 2>&1 || break
    done
  fi
  printf '%s' "$code"
}

# Which build is actually answering on :9090, taken from the running process's own
# classpath -- not from $BUILD, which is typed by hand. This check exists because a
# capture was once labelled "pr" while a still-running base Cruise Control served it;
# the A/B then compares base against base and everything "passes".
running_build() {
  # The worktree whose build output is on the classpath -- the only unambiguous
  # signal. Matching /cc-*/ anywhere in the command line is NOT enough: the log4j
  # path also contains this lab's own directory, which is what a
  # looser pattern picks up first.
  ps -eo command= 2>/dev/null | grep KafkaCruiseControlMain | grep -v grep | tr ':' '\n' \
    | grep -oE '/[^/]+/cruise-control/build/' | head -1 | cut -d/ -f2
}

assert_build() {
  local want="$1" running; running="$(running_build)"
  [ -n "$running" ] || { echo "FATAL: no Cruise Control is running. Start one with ./start-cc.sh"; exit 1; }
  case "$want:$running" in
    pr:cc-pr3|pr:cc-ea-lab|base:cc-base) echo "build serving :9090 -> $running (matches BUILD=$want)" ;;
    *) echo "FATAL: BUILD=$want but :9090 is served by $running."
       echo "       Start the right one and let it warm up:"
       echo "         pkill -f KafkaCruiseControlMain"
       echo "         REPO=$BUILDS_DIR/cc-${want/pr/pr3} OVERLAY=pr3/overlays/overlay-pr3.properties ./start-cc.sh"
       exit 1 ;;
  esac
}

capture() {
  local d="pr3/runs/$LABEL"
  assert_build "${BUILD:?set BUILD=pr or BUILD=base}"
  # Every number below comes out of the cluster model, so refuse to capture until
  # the model is actually populated -- see wait_model_ready in lib.sh.
  wait_model_ready "${MIN_PARTITIONS:-23}" || exit 1
  mkdir -p "$d"
  echo "capturing into $d  (build=${BUILD:-?})"

  # --- ground truth, from Kafka and from the config, not from the code under test
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
    | tail -1 > "$d/logdirs.json"
  : > "$d/describe.txt"
  for t in $(python3 plan/placement.py topics | awk '{print $1}'); do
    K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$t" >> "$d/describe.txt"
  done
  cp cc/capacity-jbod.json "$d/capacity.json"
  curl -sS -m 30 "$CC/partition_load?json=true&entries=1000" -o "$d/partition_load.json"

  python3 - "$d" <<'PY'
import json, os, re, sys
d = sys.argv[1]
props = {}
for ln in open("cc/cruisecontrol-lab.properties"):
    if "=" in ln and not ln.lstrip().startswith("#"):
        k, _, v = ln.partition("=")
        props[k.strip()] = v.strip()          # last definition wins, as java.util.Properties does
json.dump({
    "build": os.environ.get("BUILD", "?"),
    "build_repo": open("cc/.running-build").read().split("\t")[0].strip()
                  if os.path.exists("cc/.running-build") else "?",
    "build_head": open("cc/.running-build").read().split("\t")[-1].strip()
                  if os.path.exists("cc/.running-build") else "?",
    "disk_balance_threshold": float(props["disk.balance.threshold"]),
    "disk_capacity_threshold": float(props["disk.capacity.threshold"]),
    "intra_broker_goals": [g.rsplit(".", 1)[-1] for g in props["intra.broker.goals"].split(",")],
    "removed_broker": int(os.environ["REMOVE_BROKER"]),
    "removed_logdir": os.environ["REMOVE_DISK"],
}, open(os.path.join(d, "config.json"), "w"), indent=1)
PY

  # --- the responses PR #3 changes -------------------------------------------
  hr; echo "rebalance dry run (verbose) -- proposals, per-goal stats, before/after, load tables"
  fetch "$d/rebalance-dryrun.json" POST "rebalance?rebalance_disk=true&dryrun=true&verbose=true&json=true"
  fetch "$d/rebalance-dryrun.txt"  POST "rebalance?rebalance_disk=true&dryrun=true&verbose=true"
  grep -oE 'Optimization has.*moves' "$d/rebalance-dryrun.txt" | sed 's/^/  /' || true
  grep -oE 'Disk balance \(before -> after\):.*' "$d/rebalance-dryrun.txt" | sed 's/^/  /' || true

  hr; echo "NORMAL (non-disk) rebalance -- proves the inter-broker path is untouched"
  # No rebalance_disk: the cluster model is then built WITHOUT disk information, which
  # is also the shape a non-JBOD cluster produces. Every disk-level thing PR #3 adds
  # must be absent here, and this response must be identical on both builds.
  # Needs broker.rack set (see config/bN/server.properties) or the default goal list
  # dies in RackAwareGoal before producing a proposal.
  fetch "$d/rebalance-nondisk.json" POST "rebalance?dryrun=true&verbose=true&json=true"
  fetch "$d/rebalance-nondisk.txt"  POST "rebalance?dryrun=true&verbose=true"
  grep -oE 'Optimization has.*moves' "$d/rebalance-nondisk.txt" | sed 's/^/  /' || true

  hr; echo "proposals (verbose), disk mode and normal inter-broker mode"
  # GET, not POST: /proposals is a GET endpoint and answers a POST with
  # "Unrecognized endpoint in request '/proposals'".
  fetch "$d/proposals-disk.json"  GET "proposals?rebalance_disk=true&verbose=true&json=true"
  # The DEFAULT goal list, which only works because every broker now reports its own
  # rack. All this request is for is an INTER-broker proposal list, to confirm it
  # carries no logdir fields.
  fetch "$d/proposals-inter.json" GET "proposals?verbose=true&json=true"

  hr; echo "load with per-disk info"
  curl -sS -m 40 "$CC/load?json=true&populate_disk_info=true&allow_capacity_estimation=true" \
    -o "$d/load-diskinfo.json"
  curl -sS -m 40 "$CC/load?populate_disk_info=true&allow_capacity_estimation=true" \
    -o "$d/load-diskinfo.txt"

  hr; echo "remove_disks (dryrun) broker $REMOVE_BROKER $REMOVE_DISK"
  local q="remove_disks?brokerid_and_logdirs=$REMOVE_BROKER-$REMOVE_DISK&dryrun=true"
  fetch "$d/remove-disks-verbose.json" POST "$q&verbose=true&json=true"
  fetch "$d/remove-disks-verbose.txt"  POST "$q&verbose=true"
  fetch "$d/remove-disks-plain.json"   POST "$q&json=true"

  # The four parameters PR #3 adds to this endpoint; the base build answers 400 to
  # each ("Unrecognized parameter"). Probed LAST and drained one at a time: each
  # ACCEPTED probe starts a user task, and once max.active.user.tasks are active the
  # next request fails with HTTP 500 "There are already N active user tasks" -- which
  # is indistinguishable from a rejected parameter if you only read the status code.
  : > "$d/remove-disks-http.tsv"
  local p
  for p in "verbose=true" "get_response_schema=true" "allow_capacity_estimation=true" "doAs=lab"; do
    printf '%s\t%s\n' "$p" "$(drain "$q&$p&json=true")" >> "$d/remove-disks-http.tsv"
  done
  python3 pr3/verify.py codes "$d"
  sed 's/^/  /' "$d/remove-disks-http.json"

  hr; echo "captured:"; ls -la "$d" | tail -n +2 | awk '{printf "  %7s  %s\n", $5, $9}'
}

# Just the non-disk control case, for re-taking it on both builds after ./pr3/skew.sh
# without repeating a full capture.
nondisk() {
  local d="pr3/runs/$LABEL"
  assert_build "${BUILD:?set BUILD=pr or BUILD=base}"
  wait_model_ready "${MIN_PARTITIONS:-23}" || exit 1
  mkdir -p "$d"
  fetch "$d/rebalance-nondisk.json" POST "rebalance?dryrun=true&verbose=true&json=true"
  fetch "$d/rebalance-nondisk.txt"  POST "rebalance?dryrun=true&verbose=true"
  python3 - "$d" <<'PY'
import json, sys
d = json.load(open(sys.argv[1] + "/rebalance-nondisk.json"))
if "errorMessage" in d:
    print("  ERROR:", d["errorMessage"][:200]); raise SystemExit(1)
s, props = d["summary"], d.get("proposals", [])
print(f"  {s['numReplicaMovements']} inter-broker moves, {s['numLeaderMovements']} leadership moves, "
      f"{len(props)} proposals, {sum(1 for p in props if 'oldReplicaLogdirs' in p)} of them with logdirs")
print("  goals that acted:", [g["goal"] for g in d["goalSummary"] if g["status"] != "NO-ACTION"] or "none")
print("  disk fields in summary:", [k for k in s if "Disk" in k] or "none")
PY
}

case "$CMD" in
  capture) [ -n "$LABEL" ] || { echo "usage: BUILD=pr ./pr3/run.sh capture <label>"; exit 2; }; capture ;;
  nondisk) [ -n "$LABEL" ] || { echo "usage: BUILD=pr ./pr3/run.sh nondisk <label>"; exit 2; }; nondisk ;;
  verify)  python3 pr3/verify.py verify "pr3/runs/$LABEL" ;;
  compare) python3 pr3/verify.py compare "pr3/runs/$LABEL" "pr3/runs/${3:?need two labels}" ;;
  *) sed -n '2,25p' "$0"; exit 2 ;;
esac
