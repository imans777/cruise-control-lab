#!/usr/bin/env bash
# Put one cell of the PR #20 A/B on :9090.
#   ./pr20/cc.sh <v2|pr|base> [plain|phantom|defaultgoals|scalar|selfheal|tight]      (default plain)
#   plain         the lab baseline (+ replica.count.balance.threshold=1.02)
#   phantom       capacity declares a /var/lib/kafka/d5 Kafka does not have (PR side: a real broker rejection)
#   defaultgoals  the two intra-broker goals appended to default.goals
#   scalar        defaultgoals + a NON-JBOD capacity file (DISK one number)
#   selfheal      defaultgoals + goal-violation self-healing on (PR side, optional)
#   tight         plain + broker 3's d1 declared at 1700 MB and disk.balance.threshold=2.0 (the transient over-full disk)
# v2 = $BUILDS_DIR/cc-pr20-v2 (branch pr20-fixes: the rebased PR + the review fixes); pr = $BUILDS_DIR/cc-pr20 at b32d49d5 (the PR
# before the fixes); base = $BUILDS_DIR/cc-pr10-base at b2bea48e (shared, read-only).
# Every cell logs with pr20/log4j2-pr20.properties: the AdminClient ledger (logs/adminclient.log) and the
# ALTER_REPLICA_LOG_DIRS / ALTER_PARTITION_REASSIGNMENTS requests with their paths (logs/netclient.log).
. "$(dirname "$0")/../lib.sh"
PRN=20; . "$LAB/prkit.sh"
S="${1:-}"; V="${2:-plain}"
case "$S" in
  "")   echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  v2)   REPO=$BUILDS_DIR/cc-pr20-v2;   WANT=$(git -C $BUILDS_DIR/cc-pr20-v2 rev-parse --short=8 pr20-fixes) ;;
  pr)   REPO=$BUILDS_DIR/cc-pr20;      WANT=b32d49d5 ;;
  base) REPO=$BUILDS_DIR/cc-pr10-base; WANT=b2bea48e ;;
  *) echo "FATAL: side must be v2 | pr | base"; exit 1 ;;
esac
[ -f "$PD/overlays/$V.properties" ] || { echo "FATAL: no cell '$V'"; exit 1; }
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
C="$S-$V"
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/$V.properties" "$PD/log4j2-pr20.properties"
