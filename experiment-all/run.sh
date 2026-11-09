#!/usr/bin/env bash
# experiment-all on the lab: each PR's OWN scenarios, rerun with experiment-all serving in place of that
# PR's build. Nothing in pr<N>/ is rewritten: start-cc.sh swaps the PR's worktree for the frozen
# experiment-all copy ($BUILDS_DIR/cc-ea-lab, refreshed by ./experiment-all/ea.sh lab) when EA_REPLACES names it.
# The PR's base cells stay what they were, so an A/B there reads "base vs experiment-all".
#
#   ./experiment-all/run.sh        the list
#   ./experiment-all/run.sh N      run item N (output: experiment-all/runs/<N>-<sha>.log)
#   ./experiment-all/run.sh cc     what is serving :9090
. "$(dirname "$0")/../lib.sh"
EA=${EA_COPY:-$BUILDS_DIR/cc-ea-lab}   # EA_COPY=<another frozen copy>
EAD=$LAB/experiment-all
mkdir -p "$EAD/runs"
SHA=$(git -C "$EA" rev-parse --short=8 HEAD)

# (25/26: pr24's own displacement, hot:3, stays inside ReplicaDistributionGoal's band on this layout -- pr29's
#  default hot:3 idle:2 leaves it.)
# item | driver dir | args | the PR worktree the driver asks for | one line | [copy: tip|pre35] | [pre: cell switch] | [env for the driver]
# PR #35 is out of experiment-all for now (2026-10-30: bugs to fix first), so every item runs on the tip copy.
# pre35 marks the items that had to run on $BUILDS_DIR/cc-ea-lab-pre35(fix) while #35 was in the branch: #35's disk check
# refuses every movement on this JBOD lab (all log dirs share the host's one volume). EA_PRE35=<copy> still sends them
# to another copy. #35 is not in the plan any more: its item 24 is gone (./pr35/ still tests #35 alone).
ITEMS=(
  "1|pr3|capture+verify|$BUILDS_DIR/cc-pr3|#3: disk-level stats of rebalance_disk / remove_disks vs ground truth (dry runs)"
  "2|pr8|1|$BUILDS_DIR/cc-pr8|#8: a capacity-config disk Kafka does not have is ignored (dry run)"
  "3|pr8|6|$BUILDS_DIR/cc-pr8|#8: a FAILED log dir the capacity config does not list: 200, no NPE (fails b3/d4, restores)"
  "4|pr10|1|$BUILDS_DIR/cc-pr10|#10: nothing achievable -> the goal gives up at once (~1 ms, base ~6000 ms)"
  "5|pr10|4|$BUILDS_DIR/cc-pr10|#10: the one-way swap (base / c1 / experiment-all)"
  "6|pr7|3|$BUILDS_DIR/cc-pr7|#7: loose intra band (1.4) under the shipped disk.balance.threshold (1.1)"
  "7|pr7|4|$BUILDS_DIR/cc-pr7|#7: strict intra band (1.1) under a loose disk.balance.threshold (1.4)"
  "8|pr7|6|$BUILDS_DIR/cc-pr7|#7: the inter-broker disk goal still reads disk.balance.threshold"
  "9|pr3|alone|$BUILDS_DIR/cc-pr3|#3 ALONE (cc-pr3), same verifier: the A/B partner of item 1"
  "10|pr1|1|$BUILDS_DIR/cc-pr1|#1: destination_broker_ids scopes a disk rebalance (+ 1->3: stats of the scoped brokers)"
  "11|pr1|2|$BUILDS_DIR/cc-pr1|#1: where rebalance_disk_broker_by_broker is legal (dry run)"
  "12|pr4|2|$BUILDS_DIR/cc-pr4|#4: /proposals dest=3 -- base swaps onto 1 and 2, ea proposes nothing (dry run)|pre35"
  "13|pr4|7|$BUILDS_DIR/cc-pr4|#4 CONTROL: rebalance_disk=true + dest=3, intra path untouched (dry run)|pre35"
  "14|pr6|3|$BUILDS_DIR/cc-pr6|#6: included_topics regex + precedence over __.* vs the workaround (dry run)|pre35|./pr6/run.sh prep"
  "15|pr6|7|$BUILDS_DIR/cc-pr6|#6: rebalance_disk restricted to the included topics (dry run)|pre35|./pr6/run.sh prep"
  "16|pr30|2|$BUILDS_DIR/cc-pr30|#30 on #25: operator's cluster-wide DEFAULT rate -- the clear converges (EXECUTES)|pre35|./pr30/run.sh reset && ./pr30/run.sh prep"
  "17|pr30|7|$BUILDS_DIR/cc-pr30|#30 on #25: kafka3 down mid-move -- retained, swept on return (EXECUTES, KAFKA3)|pre35|./pr30/run.sh reset && ./pr30/run.sh prep"
  "18|pr13|6|$BUILDS_DIR/cc-pr13|#13 on #25+#30: adjuster OFF mid-execution, throttles freeze (EXECUTES)|pre35|./pr13/cc.sh on"
  "19|pr2|1|$BUILDS_DIR/cc-pr2|#2: stop a disk rebalance mid-copy -- rollback (EXECUTES)|pre35|./pr2/cc.sh pr"
  "20|pr26|1|$BUILDS_DIR/cc-pr26|#26: a disk imbalance is detected (detector)|pre35|./pr26/cc.sh detect"
  "21|pr26|8|$BUILDS_DIR/cc-pr26|#26 + D6: detected, self-healed, throttled -- only violating brokers (EXECUTES)|pre35|SIDE=pr ./pr26/cc.sh selfheal"
  "22|pr17|1|$BUILDS_DIR/cc-pr17|#17: raise the replication throttle of a running rebalance (EXECUTES)|pre35|./pr17/cc.sh pr"
  "23|pr17|4|$BUILDS_DIR/cc-pr17|#17: raise the log dir throttle of a running disk rebalance (EXECUTES)|pre35|./pr17/cc.sh pr"
  "24|pr24|1|$BUILDS_DIR/cc-pr24|#24: MBean inventory at idle (Sensors.md compared in sE.sh: the driver reads #24's own)|tip|./pr24/cc.sh pr"
  "25|pr24|3|$BUILDS_DIR/cc-pr24|#24: throttled inter-broker rebalance -- total/finished/in-exec/remaining gauges (EXECUTES)|tip|./pr24/cc.sh pr && python3 pr29/displace.py && sleep 25"
  "26|pr24|4|$BUILDS_DIR/cc-pr24|#24: stop mid-task, rejected 2nd POST, stop_ongoing_execution (EXECUTES)|tip|./pr24/cc.sh pr && python3 pr29/displace.py && sleep 25"
  "27|pr24|11|$BUILDS_DIR/cc-pr24|#24: intra-broker rebalance_disk -- intra gauges vs -future dirs (EXECUTES)|tip|./pr24/cc.sh pr"
  "28|pr29|1|$BUILDS_DIR/cc-pr29|#29: in-flight progress of a throttled disk rebalance vs kafka-log-dirs (EXECUTES)|tip|./pr29/cc.sh pr"
  "29|pr29|4|$BUILDS_DIR/cc-pr29|#29: a stalled movement alerts in seconds (EXECUTES)|tip|./pr29/cc.sh stuck"
  "30|pr29|5|$BUILDS_DIR/cc-pr29|#29: the inter-broker path under replication_throttle (EXECUTES)|tip|./pr29/cc.sh pr"
  "31|pr29|8|$BUILDS_DIR/cc-pr29|#29: the two executor metrics over JMX|tip|./pr29/cc.sh pr"
  "32|pr15v2|1|$BUILDS_DIR/cc-pr15-v2|#15 v2: CONTROL: throttled execution, the state file comes and goes (EXECUTES)|tip"
  "33|pr15v2|2|$BUILDS_DIR/cc-pr15-v2|#15 v2: kill -9 mid-move, resume off: cleanup, then clean (KILL) (EXECUTES)|tip"
  "34|pr15v2|3|$BUILDS_DIR/cc-pr15-v2|#15 v2: kill -9 mid-move, resume on: resumed, slow move adopted (KILL) (EXECUTES)|tip"
  "35|pr15v2|4|$BUILDS_DIR/cc-pr15-v2|#15 v2: SIGTERM mid-move, resume on: rolled back, re-run (TERM) (EXECUTES)|tip"
  "36|pr15v2|5|$BUILDS_DIR/cc-pr15-v2|#15 v2: DIVERGED: a replica moved outside the plan while CC is down -> no resume (EXECUTES)|tip"
  "37|pr15v2|6|$BUILDS_DIR/cc-pr15-v2|#15 v2: an operator's broker rates set while CC is down are KEPT (EXECUTES)|tip"
  "38|pr15v2|7|$BUILDS_DIR/cc-pr15-v2|#15 v2: an operator's cluster-wide DEFAULT rate at recovery: no wedge (EXECUTES)|tip"
  "39|pr15v2|8|$BUILDS_DIR/cc-pr15-v2|#15 v2: slow in-flight move during the cleanup: refused, stop cancels it (EXECUTES)|tip"
  "40|pr15v2|9|$BUILDS_DIR/cc-pr15-v2|#15 v2: slow in-flight move, cleanup timeout 60 s: cancelled by itself (EXECUTES)|tip"
  "41|pr15v2|10|$BUILDS_DIR/cc-pr15-v2|#15 v2: a 2 h old state (resume on): not resumed (EXECUTES)|tip"
  "42|pr15v2|11|$BUILDS_DIR/cc-pr15-v2|#15 v2: stop_proposal_execution on a RESUMED execution (EXECUTES)|tip"
  "43|pr15v2|12|$BUILDS_DIR/cc-pr15-v2|#15 v2: kafka3 DOWN at the restart (with D3: retained and swept on return) (EXECUTES)|tip"
  "44|pr15x30|1|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: CONTROL: the state file comes and goes (EXECUTES)|tip||CELLS=wired"
  "45|pr15x30|2|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: kill -9 mid-move, resume off: cleanup waits, then unthrottles (EXECUTES)|tip||CELLS=wired"
  "46|pr15x30|3|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: kill -9 mid-move, resume on: adopted, re-throttled, finished (EXECUTES)|tip||CELLS=wired"
  "47|pr15x30|4|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: SIGTERM mid-move, resume off: rolled back, file kept (EXECUTES)|tip||CELLS=wired"
  "48|pr15x30|5|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: SIGTERM mid-move, resume on: rolled back, re-run (EXECUTES)|tip||CELLS=wired"
  "49|pr15x30|6|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: double crash during the cleanup wait (EXECUTES)|tip||CELLS=wired"
  "50|pr15x30|7|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: double crash while the resumed execution runs (EXECUTES)|tip||CELLS=wired"
  "51|pr15x30|8|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: operator's cluster-wide DEFAULT rate at recovery (EXECUTES)|tip||CELLS=wired"
  "52|pr15x30|9|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: kafka3 down mid-move, kill -9 before it is back (D3: retained across the restart) (EXECUTES)|tip||CELLS=wired"
  "53|pr15x30|10|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: same with a graceful restart (D3) (EXECUTES)|tip||CELLS=wired"
  "54|pr15x30|11|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: kill -9, kafka3 DOWN at the restart (D3) (EXECUTES)|tip||CELLS=wired"
  "55|pr15x30|12|$BUILDS_DIR/cc-pr15x30w|#15 x #30 + D3 wiring: LONG: a writer fights broker 1's rate during the cleanup (~20 min) (EXECUTES)|tip||CELLS=wired"
  "56|pr1|11|$BUILDS_DIR/cc-pr1|#1 bug 1: rebalance_disk on a broker with an offline log dir is refused; brokers 1,2 run (EXECUTES)|tip|./pr1/cc.sh pr"
  "57|pr38|1|$BUILDS_DIR/cc-f4|#38 CONTROL: RF1->RF3 of lab-pr38-x, per-logdir limit off (EXECUTES)|tip"
  "58|pr38|2|$BUILDS_DIR/cc-f4|#38: the same with num.concurrent.partition.movements.per.logdir=1 (EXECUTES)|tip"
  "59|pr39|1|$BUILDS_DIR/cc-f2|#39: rebalance + queued disk rebalance, one user task (EXECUTES)|tip"
  "60|pr39|2|$BUILDS_DIR/cc-f2|#39: stop during the rebalance drops the queued disk rebalance (EXECUTES)|tip"
  "61|pr39|4|$BUILDS_DIR/cc-f2|#39: nothing to move between brokers -> the disk rebalance starts right away (EXECUTES)|tip"
  "62|pr37|1|$BUILDS_DIR/cc-f3|#37: excluded_topics with min-leaders pattern .* -> held, not failed (dry run)|tip|./pr37/cc.sh pr"
  "63|pr37|2|$BUILDS_DIR/cc-f3|#37: RF change while another topic is short of leaders -> held, not failed (dry run)|tip|./pr37/cc.sh pr"
  "64|pr37|4|$BUILDS_DIR/cc-f3|#37 x #34: a pinned min-leaders topic under .* stays in its broker set (dry run)|tip|./pr37/cc.sh pin"
  "65|pr39|6|$BUILDS_DIR/cc-f2|#39 x #1 x #26: queued disk rebalance broker by broker, with a log dir throttle (EXECUTES)|tip"
)

field() { echo "$1" | cut -d'|' -f"$2"; }

list() {
  hr
  echo "experiment-all reruns -- lab copy $EA @ $SHA ($(git -C "$EA" log -1 --format=%s | cut -c1-60))"
  hr
  for it in "${ITEMS[@]}"; do printf '  %2s  %-5s %-15s %s\n' "$(field "$it" 1)" "$(field "$it" 2)" "$(field "$it" 3)" "$(field "$it" 5)"; done
  hr
}

serving() {
  local pid; pid=$({ pgrep -f 'java.*KafkaCruiseControlMain' || true; } | head -1)
  [ -n "$pid" ] || { echo "  :9090: nothing running"; return; }
  echo "  :9090: pid $pid, cwd $(lsof -p "$pid" -a -d cwd 2>/dev/null | awk 'NR>1{print $NF}'), stdout $(lsof -p "$pid" -a -d 1 2>/dev/null | awk 'NR>1{print $NF}')"
}

run_pr3() {
  # PR #3's driver captures against whatever serves :9090; start the build (default: the lab copy) with #3's overlay first.
  local repo="${1:-$EA}" label="${2:-ea-$SHA}"
  local out="$EAD/runs/cc-pr3-$label-$(date +%H%M%S).out"
  ensure_build "$repo"
  pkill -f KafkaCruiseControlMain || true; sleep 3
  REPO="$repo" OVERLAY="$LAB/pr3/overlays/overlay-pr3.properties" python3 "$LAB/detach.py" "$out" "$LAB/start-cc.sh"
  for _ in $(seq 1 60); do sleep 3; curl -sS -m 5 -o /dev/null "$CC/state?substates=executor" 2>/dev/null && break; done
  wait_model_ready
  "$LAB/modelcheck.sh" || true
  BUILD=pr "$LAB/pr3/run.sh" capture "$label"
  "$LAB/pr3/run.sh" verify "$label"
}

case "${1:-}" in
  "") list ;;
  cc) serving ;;
  *)
    it=""
    for x in "${ITEMS[@]}"; do [ "$(field "$x" 1)" = "$1" ] && it="$x"; done
    [ -n "$it" ] || { echo "no item $1"; list; exit 1; }
    copy="$EA"; [ "$(field "$it" 6)" = pre35 ] && copy="${EA_PRE35:-$EA}"
    # Named after the copy that serves, so runs on different builds do not overwrite each other.
    # ... and after the Kafka version, unless it is the original 3.7.2 lab (../kver.sh).
    kv=""; [ "$KSET" != 3.7.2 ] && kv="-k$KSET"; kv="$kv${EA_LOG_SUFFIX:-}"   # e.g. -minisr2 (minisr/m4.sh)
    log="$EAD/runs/$1-$(field "$it" 2)-$(field "$it" 3 | tr '+' '_')-$(git -C "$copy" rev-parse --short=8 HEAD)$kv.log"
    echo "item $1 -> $log"
    export EA_REPO="$copy" EA_REPLACES="$(field "$it" 4)"
    {
      echo "### item $1: $(field "$it" 5)"
      echo "### experiment-all $(git -C "$copy" rev-parse --short=8 HEAD) ($(basename "$copy")), driver ./$(field "$it" 2)/run.sh $(field "$it" 3), started $(date '+%F %T')"
      if [ "$(field "$it" 3)" = alone ]; then unset EA_REPO EA_REPLACES; run_pr3 "$BUILDS_DIR/cc-pr3" "pr3-alone-$(date +%m%d)"
      elif [ "$(field "$it" 2)" = pr3 ]; then run_pr3
      else
        # PR #1's dry runs answer from whatever serves :9090: put its PR cell (= experiment-all here) there first.
        if [ "$(field "$it" 2)" = pr1 ]; then "$LAB/pr1/cc.sh" pr; wait_model_ready; fi
        pre="$(field "$it" 7)"
        # A cell script's exit status is not a verdict (e.g. pr29/cc.sh ends with a grep that may match nothing).
        if [ -n "$pre" ]; then echo "### pre: $pre (served by $(basename "$copy"))"; (cd "$LAB" && eval "$pre") || true; wait_model_ready || true; fi
        drvenv="$(field "$it" 8)"
        if [ -n "$drvenv" ]; then echo "### driver env: $drvenv"; env $drvenv "$LAB/$(field "$it" 2)/run.sh" "$(field "$it" 3)"
        else "$LAB/$(field "$it" 2)/run.sh" "$(field "$it" 3)"; fi
      fi
      echo "EXIT $? $(date '+%F %T')"
    } 2>&1 | tee "$log"
    ;;
esac
