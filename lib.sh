# Shared settings for the lab scripts. Sourced, not executed.
set -o errexit -o nounset -o pipefail

LAB="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$LAB"

# Machine-specific settings -- where the builds live, which Gradle and JDK to use -- go in local.env,
# which is gitignored; local.env.example lists them. Read first, so that everything below defaults
# only what it leaves unset.
[ -f "$LAB/local.env" ] && . "$LAB/local.env" || true

# Where the Cruise Control builds live: one worktree per name in builds.tsv, made by ./builds.sh.
export BUILDS_DIR="${BUILDS_DIR:-$LAB/builds}"

# The PR #16 build and the baseline (upstream main). start-cc.sh picks one via REPO.
REPO_PR="${REPO_PR:-$BUILDS_DIR/cc-pr16}"
REPO_MAIN="${REPO_MAIN:-$BUILDS_DIR/cruise-control-main}"

# JDK 17. JAVA_HOME wins; on macOS java_home finds one; otherwise `java` on PATH.
if [ -z "${JAVA_HOME:-}" ] && [ -x /usr/libexec/java_home ]; then
  JAVA_HOME=$(/usr/libexec/java_home -v 17 2>/dev/null || true)
fi
[ -n "${JAVA_HOME:-}" ] && export JAVA_HOME
export JAVA="${JAVA_HOME:+$JAVA_HOME/bin/}java"

# The build that serves when <dir> is asked for: experiment-all/run.sh puts EA_REPO in place of
# EA_REPLACES (start-cc.sh does the swap).
served_repo() {
  if [ -n "${EA_REPO:-}" ] && [ "${EA_REPLACES:-}" = "$1" ]; then printf '%s' "$EA_REPO"; else printf '%s' "$1"; fi
}

# ensure_build <dir> [short-sha]: <dir> must be a built worktree, at <short-sha> if one is given.
# A dir under $BUILDS_DIR that is missing or unbuilt is made by ./builds.sh first; any other dir
# must already be built. When experiment-all serves in its place, that build is the one ensured.
ensure_build() {
  local want="${2:-}" dir; dir=$(served_repo "$1")
  [ "$dir" = "$1" ] || want=
  if [ ! -d "$dir/cruise-control/build/dependant-libs" ]; then
    case "$dir" in
      "$BUILDS_DIR"/*) "$LAB/builds.sh" "${dir#"$BUILDS_DIR"/}" >&2 ;;
      *) echo "FATAL: $dir is not built"; exit 1 ;;
    esac
  fi
  if [ -n "$want" ] && [ "$(git -C "$dir" rev-parse --short=8 HEAD)" != "$want" ]; then
    echo "FATAL: $dir is not at $want (./builds.sh shows every build's commit)"; exit 1
  fi
}

# Free space in whole GB on the volume holding <path> (POSIX df, so BSD and GNU agree).
free_gb() { df -Pk "$1" | awk 'NR==2{print int($4 / 1048576)}'; }

# sed -i for both BSD (macOS) and GNU sed.
sedi() { if sed --version >/dev/null 2>&1; then sed -i "$@"; else sed -i '' "$@"; fi; }

NET=cclab
# In-container bootstrap (for CLI tools run inside the brokers)
BS_INT=kafka1:9092,kafka2:9092,kafka3:9092
# Host bootstrap (for Cruise Control, which runs on the host)
BS_EXT=localhost:19092,localhost:19093,localhost:19094
CC=http://localhost:9090/kafkacruisecontrol

# .env holds only CLUSTER_ID, because docker compose reads it too and needs
# plain KEY=VALUE. Knobs live here so that `RATE_SCALE=2 ./load.sh` wins.
# `|| true` matters: with errexit a missing .env would abort the first setup run.
# An explicit PROFILE=... on the command line must beat the one persisted in
# .env, or `PROFILE=coexist ./setup.sh` is silently ignored and the profile-change
# teardown never fires. Sourcing .env assigns unconditionally, so stash the
# incoming value first and restore it afterwards.
_PROFILE_ARG="${PROFILE:-}"
[ -f "$LAB/.env" ] && . "$LAB/.env" || true
[ -n "$_PROFILE_ARG" ] && PROFILE="$_PROFILE_ARG"

# The Kafka image comes with the data set: .env carries KAFKA_IMAGE (docker compose reads it too), and
# ./kver.sh parks one version's data and brings back another's. No KAFKA_IMAGE = the original 3.7.2 lab.
IMG="${KAFKA_IMAGE:-apache/kafka:3.7.2}"
# The data set's name: its version, or <version>-<tag> for a second set of the same version (./kver.sh 3.7.2-fresh).
KSET="${KAFKA_SET:-${IMG#apache/kafka:}}"

# Which scenario plan/placement.py builds. "coexist" is designed so BOTH the I/O
# and the disk-usage goal start violated and both can reach FIXED; "hotspot" is
# the original I/O-only hotspot. Exported so placement.py sees it.
export PROFILE="${PROFILE:-coexist}"

# Disks per broker. The "indivisible" profile needs FOUR so that its six
# non-empty replicas per broker cannot be split evenly (6 into 4). Everything
# downstream -- server.properties log.dirs, the capacity file, placement.py,
# disk.sh, stop.sh -- derives from this, so changing it is a one-line change
# plus a ./stop.sh --wipe && ./setup.sh rebuild (log dirs must be formatted).
case "$PROFILE" in
  indivisible|stacked) export NDISKS="${NDISKS:-4}" ;;
  *)           export NDISKS="${NDISKS:-3}" ;;
esac
# d1 d2 ... dN
disk_list() { for i in $(seq 1 "$NDISKS"); do printf 'd%s ' "$i"; done; }

RECORD_SIZE=10240
PREFILL_THROUGHPUT="${PREFILL_THROUGHPUT:-2000}"   # records/s per topic during pre-fill
RATE_SCALE="${RATE_SCALE:-1}"                      # divide every steady produce rate
READ_WEIGHT="${READ_WEIGHT:-1.0}"                  # only for the ./diskio.sh report

# Run a Kafka CLI tool inside broker 1.
# stdin is detached: "docker compose exec" consumes it, which would otherwise
# swallow the rest of a `while read` loop that calls this.
K() { docker compose exec -T kafka1 "/opt/kafka/bin/$@" </dev/null; }

need_docker() {
  # Bounded on purpose. `docker info` does NOT fail when Docker Desktop's VM has
  # been stopped while its backend keeps running (./engine.sh stop leaves exactly
  # that state) -- the CLI waits indefinitely, so every script that called this
  # would hang instead of reporting anything.
  local code=000
  for sk in ${DOCKER_HOST:+"${DOCKER_HOST#unix://}"} "${DOCKER_SOCK:-$HOME/.docker/run/docker.sock}" /var/run/docker.sock; do
    [ -S "$sk" ] || continue
    code=$(curl -s -m 3 --unix-socket "$sk" http://localhost/_ping \
             -o /dev/null -w '%{http_code}' 2>/dev/null) || true
    [ "${code:-000}" = "200" ] && return 0
  done
  echo "FATAL: Docker's engine is not answering. Start it with ./engine.sh start"
  exit 1
}

check_placement() {
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
    | tail -1 > reassign/logdirs.json
  python3 plan/placement.py verify reassign/logdirs.json >/dev/null 2>&1
}

# The profile the data on disk was actually built for. Switching profile changes
# the topics AND the disk count (3 vs 4 log dirs), so the old cluster cannot host
# the new scenario: stale topics keep producing load, the capacity file no longer
# matches log.dirs, and a leftover formatted d4 breaks the next format. Record it
# and tear down automatically rather than leaving a half-converted cluster.
# Where a PR's artifacts go. Everything PR-SPECIFIC -- outputs, overlays, notes,
# drivers -- lives under <lab>/pr<N>/ so that the lab root stays the shared rig and
# you can always tell which PR a file belongs to. Without PR set, runs land in
# <lab>/runs/ rather than scattering over the root.
#   PR=16 ./bench.sh sweep-w05   -> pr16/runs/bench-sweep-w05-*.txt
#   PR=3  ./trials.sh 5 order    -> pr3/runs/trials-order.tsv
PR="${PR:-}"
if [ -n "${OUT_DIR:-}" ]; then :
elif [ -n "$PR" ]; then OUT_DIR="$LAB/pr$PR/runs"
else OUT_DIR="$LAB/runs"; fi
mkdir -p "$OUT_DIR"

BUILT_PROFILE_FILE="$LAB/.built-profile"

built_profile() { [ -f "$BUILT_PROFILE_FILE" ] && cat "$BUILT_PROFILE_FILE" || true; }
mark_profile_built() { printf '%s\n' "$PROFILE" > "$BUILT_PROFILE_FILE"; }

# Called by setup.sh before anything is created.
ensure_profile_clean() {
  local built; built="$(built_profile)"
  [ -z "$built" ] && return 0
  [ "$built" = "$PROFILE" ] && return 0
  hr
  echo "PROFILE CHANGE: '$built' -> '$PROFILE'"
  echo "  The running cluster was built for '$built': different topics, and"
  echo "  possibly a different number of log dirs. Stopping the Kafka containers"
  echo "  and the load generators, and wiping the log dirs, so '$PROFILE' starts"
  echo "  from a clean, correctly formatted cluster."
  ./stop.sh --wipe
  hr
  # stop.sh --wipe removes .env, so CLUSTER_ID is regenerated below. Re-export
  # PROFILE because sourcing a now-deleted .env cannot supply it.
  export PROFILE
}

# Called by every script that assumes the data matches the profile.
require_profile_built() {
  local built; built="$(built_profile)"
  if [ -z "$built" ]; then
    echo "FATAL: no cluster has been built yet. Run: PROFILE=$PROFILE ./setup.sh"; exit 1
  fi
  if [ "$built" != "$PROFILE" ]; then
    echo "FATAL: the cluster on disk was built for profile '$built' but PROFILE=$PROFILE."
    echo "       Run 'PROFILE=$PROFILE ./setup.sh' -- it will stop the old containers,"
    echo "       wipe the log dirs and reformat for '$PROFILE'."
    exit 1
  fi
}

# Kafka 3.7.2 stops honouring retention.bytes on a broker that has just done
# log-dir moves: replicas grow unbounded until the broker restarts. Measured on
# 2026-10-12: `hot` replicas at a 100 MB cap reached 810 MB. Any size-based
# conclusion taken before this is cleared is wrong, so restart, then WAIT for the
# trim and report whether it actually happened.
#   clear_retention_stall [max_mb_tolerance_factor]
clear_retention_stall() {
  local factor="${1:-1.6}"
  docker compose restart >/dev/null 2>&1
  wait_for_brokers >/dev/null || return 1
  ./elect.sh >/dev/null 2>&1 || true
  local i
  for i in $(seq 1 40); do
    K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
      | tail -1 > reassign/logdirs.json
    if python3 - "$factor" <<'PYEOF'
import json, os, sys
sys.path.insert(0, "plan")
from placement import TOPICS
factor = float(sys.argv[1])
d = json.load(open("reassign/logdirs.json"))
bad = []
for b in d["brokers"]:
    for ld in b["logDirs"]:
        for p in ld["partitions"]:
            t = p["partition"].rsplit("-", 1)[0]
            cap = TOPICS.get(t, {}).get("size_mb", 0)
            if cap and p["size"] / 1048576 > cap * factor:
                bad.append((p["partition"], round(p["size"] / 1048576), cap))
if bad:
    print("  still oversized: " + ", ".join(f"{n}={s}MB(cap {c})" for n, s, c in sorted(bad)[:6]))
    sys.exit(1)
PYEOF
    then
      echo "  retention trimmed: every replica within ${factor}x its cap"
      return 0
    fi
    sleep 15
  done
  echo "  WARNING: retention never trimmed; size numbers below are NOT trustworthy"
  return 0
}

# Wait until Cruise Control's cluster model is usable. NOT the same as "5 windows":
# a freshly restarted CC reports numMonitoredWindows=5 with numTotalPartitions=0, so
# the obvious `windows>=5 && valid==total` test passes vacuously at 0==0 and the
# caller then optimises an empty model. plan/model_ready.py also requires a partition
# count; pass the number of partitions this profile should have.
#   wait_model_ready [min_partitions] [max_wait_seconds]
wait_model_ready() {
  local want="${1:-1}" limit="${2:-600}" waited=0
  until python3 plan/model_ready.py "$want"; do
    [ "$waited" -ge "$limit" ] && { echo "  FATAL: cluster model not ready after ${limit}s"; return 1; }
    sleep 15; waited=$((waited + 15))
  done
}

wait_for_brokers() {
  local n=0
  for i in $(seq 1 90); do
    n=$(docker compose exec -T kafka1 /opt/kafka/bin/kafka-broker-api-versions.sh \
          --bootstrap-server kafka1:9092 </dev/null 2>/dev/null | grep -c '(id: ' || true)
    [ "${n:-0}" -ge 3 ] && return 0
    sleep 2
  done
  echo "FATAL: only ${n:-0} broker(s) available"; return 1
}

hr() { printf '%s\n' "------------------------------------------------------------------"; }
