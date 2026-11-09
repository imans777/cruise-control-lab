#!/usr/bin/env bash
# Stop the lab making the host unresponsive (Docker Desktop on macOS; 1 and 4 work with any engine).
#
#   ./limits.sh          what the VM and the containers are ALLOWED, and what they use
#   ./limits.sh 1        cap every container (CPU + memory)        -- no VM restart
#   ./limits.sh 2        cap the Docker VM itself                  -- STOPS THE CLUSTER
#   ./limits.sh 3        drop the load generators                  -- instant, free
#   ./limits.sh 4        undo 1 (remove the container caps)
#
# There are two separate ceilings and only one of them is the reason the host
# crawls:
#
#   * The Docker VM's allowance -- `cpus` and `memoryMiB` in Docker Desktop's
#     settings. This is what macOS hands to the VM, and by default it can be
#     every core. One busy moment in the lab and the VM can occupy every
#     performance core, so the window server and everything else queue behind it. Capping this is the fix; it needs the VM restarted, which
#     means the cluster goes down (the data in b1/b2/b3 survives).
#   * Per-container limits -- what the brokers and load generators may use INSIDE
#     the VM. These do not give macOS anything back by themselves, but they stop
#     one runaway broker from driving the whole VM to its ceiling, and capping a
#     container's memory also shrinks the JVM heap inside it, since the JVM sizes
#     its default heap from what it can see.
#
# The VM allowance is read and written over Docker Desktop's backend control
# socket, the one its dashboard uses -- the same socket ./engine.sh drives -- so
# this works even without the dashboard (see HARNESS.md).
. "$(dirname "$0")/lib.sh"

SOCK="${DOCKER_BACKEND_SOCK:-$HOME/Library/Containers/com.docker.docker/Data/backend.sock}"
COMPOSE="$LAB/docker-compose.yml"

# What to cap things to. Overridable, because the right numbers depend on what
# else you are running: VM_CPUS=4 ./limits.sh 2
VM_CPUS="${VM_CPUS:-6}"            # leave a few cores for the host
VM_MEM_MIB="${VM_MEM_MIB:-7168}"   # must stay above the container total below
BROKER_CPUS="${BROKER_CPUS:-1.0}"  # a broker here is I/O bound at 4.5 MB/s, not CPU bound
BROKER_MEM="${BROKER_MEM:-1500m}"  # -Xmx1g plus metaspace/direct buffers/page-cache churn
LOAD_CPUS="${LOAD_CPUS:-0.3}"
LOAD_MEM="${LOAD_MEM:-350m}"

vm_settings() { curl -s -m 5 --unix-socket "$SOCK" http://localhost/settings; }

status() {
  hr; echo "macOS"
  printf '  %s, %s cores, %s GB RAM\n' "$(sysctl -n hw.model)" "$(sysctl -n hw.ncpu)" \
         "$(( $(sysctl -n hw.memsize) / 1073741824 ))"
  printf '  load average (1/5/15 min):%s\n' "$(sysctl -n vm.loadavg | tr -d '{}')"

  hr; echo "Docker VM allowance  (what macOS hands to the VM)"
  if s=$(vm_settings) && [ -n "$s" ]; then
    printf '%s' "$s" | python3 -c '
import json, sys, subprocess
d = json.load(sys.stdin)
ncpu = int(subprocess.run(["sysctl","-n","hw.ncpu"], capture_output=True, text=True).stdout)
cpus, mem = d.get("cpus"), d.get("memoryMiB")
print(f"  cpus        {cpus} of {ncpu}" + ("   <-- the VM may take EVERY core" if cpus >= ncpu else ""))
print(f"  memoryMiB   {mem}")
sw, disk, saver = d.get("swapMiB"), d.get("diskSizeMiB"), d.get("useResourceSaver")
print(f"  swapMiB     {sw}    diskSizeMiB {disk}")
print(f"  resourceSaver {saver}   (stops the VM when nothing runs)")
'
  else
    echo "  (backend socket not answering: $SOCK)"
  fi

  hr; echo "containers: limit -> live usage"
  if (need_docker) >/dev/null 2>&1; then
    docker ps --format '{{.Names}}' | sort | while read -r c; do
      lim=$(docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' "$c" 2>/dev/null)
      set -- $lim
      cpu=$([ "${1:-0}" = "0" ] && echo "uncapped" || python3 -c "print(f'{$1/1e9:g} cpu')")
      memlim=$([ "${2:-0}" = "0" ] && echo "uncapped" || python3 -c "print(f'{$2/1048576:.0f}m')")
      printf '  %-20s %-10s %-10s\n' "$c" "$cpu" "$memlim"
    done
    echo
    docker stats --no-stream --format '  {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' | sort
  else
    echo "  (engine down)"
  fi

  hr
  cat <<'TXT'
  1  cap every container       brokers 1.0 cpu / 1500m, load generators 0.3 cpu / 350m
                               (edits docker-compose.yml + load.sh, recreates them)
  2  cap the Docker VM         6 cpus, 7168 MiB (VM_CPUS, VM_MEM_MIB) -- STOPS the cluster, then brings it back
  3  drop the load generators  ./stop-load.sh; the cluster stays warm
  4  undo 1
TXT
}

cap_containers() {
  hr; echo "capping the containers"
  python3 - "$COMPOSE" "$BROKER_CPUS" "$BROKER_MEM" <<'PY'
import re, sys
path, cpus, mem = sys.argv[1], sys.argv[2], sys.argv[3]
src = open(path).read()
block = f"""  # Resource ceiling, added by ./limits.sh. A broker here moves 4.5 MB/s and is
  # I/O bound, not CPU bound, so one core is plenty; the memory limit also makes
  # the JVM pick a smaller default heap, since it sizes it from what it can see.
  cpus: {cpus}
  mem_limit: {mem}
"""
src = re.sub(r"  # Resource ceiling, added by \./limits\.sh\..*(?:\n  #.*)*\n  cpus: .*\n  mem_limit: .*\n", "", src)
anchor = "x-kafka: &kafka\n"
assert anchor in src, "x-kafka anchor not found"
i = src.index(anchor) + len(anchor)
open(path, "w").write(src[:i] + block + src[i:])
print(f"  docker-compose.yml: brokers capped at {cpus} cpu / {mem}")
PY
  # The load generators are started by load.sh with `docker run`, not by compose.
  if ! grep -q 'LOAD_LIMITS' "$LAB/load.sh"; then
    python3 - "$LAB/load.sh" "$LOAD_CPUS" "$LOAD_MEM" <<'PY'
import sys
path, cpus, mem = sys.argv[1], sys.argv[2], sys.argv[3]
src = open(path).read()
# One shared variable, referenced by both `docker run` calls, so the cap cannot
# drift between the producer and the consumers.
decl = f'\n# Resource ceiling for the load generators, added by ./limits.sh. Capping memory\n# also shrinks each JVM\'s default heap (it sizes from what the container can see).\nLOAD_LIMITS="${{LOAD_LIMITS:---cpus {cpus} --memory {mem}}}"\n'
lines = src.splitlines(keepends=True)
for n, line in enumerate(lines):
    if line.startswith(". ") and "lib.sh" in line:
        lines.insert(n + 1, decl)
        break
src = "".join(lines).replace("docker run -d --name", "docker run -d $LOAD_LIMITS --name")
open(path, "w").write(src)
print(f"  load.sh: generators capped at {cpus} cpu / {mem}")
PY
  fi
  echo "  recreating (compose limits only take effect on a recreate, not a restart)"
  docker compose up -d >/dev/null 2>&1
  wait_for_brokers >/dev/null && echo "  brokers back" || echo "  WARNING: brokers did not come back"
  ./elect.sh >/dev/null 2>&1 || true
  if docker ps --format '{{.Names}}' | grep -q cclab-prod; then
    ./stop-load.sh >/dev/null 2>&1 || true; ./load.sh >/dev/null 2>&1 || true
    echo "  load generators restarted under the new cap"
  fi
}

uncap_containers() {
  hr; echo "removing the container caps"
  python3 - "$COMPOSE" <<'PY'
import re, sys
path = sys.argv[1]
src = open(path).read()
src = re.sub(r"  # Resource ceiling, added by \./limits\.sh\..*(?:\n  #.*)*\n  cpus: .*\n  mem_limit: .*\n", "", src)
open(path, "w").write(src)
print("  docker-compose.yml: caps removed")
PY
  python3 - "$LAB/load.sh" <<'PY'
import re, sys
path = sys.argv[1]
src = open(path).read()
src = re.sub(r"\n# Resource ceiling for the load generators.*?\nLOAD_LIMITS=.*\n", "\n", src, flags=re.S)
src = src.replace("docker run -d $LOAD_LIMITS --name", "docker run -d --name")
open(path, "w").write(src)
print("  load.sh: caps removed")
PY
  docker compose up -d >/dev/null 2>&1
  wait_for_brokers >/dev/null || true
}

cap_vm() {
  hr
  cat <<TXT
capping the Docker VM to $VM_CPUS cpus / $VM_MEM_MIB MiB

This restarts the Linux VM, so the Kafka containers and the load generators stop.
Nothing is wiped -- the log dirs are bind mounts on the host and survive -- but
Cruise Control's cluster model is rebuilt from scratch afterwards (NoopSampleStore,
so the ~100 s warm-up repeats).
TXT
  printf 'type YES to continue: '
  read -r reply
  [ "$reply" = "YES" ] || { echo "  aborted, nothing changed"; return 0; }

  local had_cc=0 had_load=0
  pgrep -f KafkaCruiseControlMain >/dev/null && had_cc=1
  docker ps --format '{{.Names}}' | grep -q cclab-prod && had_load=1

  echo "  stopping the lab"
  ./stop.sh >/dev/null 2>&1 || true

  echo "  applying the new allowance"
  vm_settings > /tmp/dd-settings-before.json
  # NOTE: `python3 - <file <<'PY'` cannot work -- the heredoc IS stdin, so the
  # script would be read instead of the data. Pass the file as an argument.
  python3 - /tmp/dd-settings-before.json "$VM_CPUS" "$VM_MEM_MIB" > /tmp/dd-settings-after.json <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
d["cpus"] = int(sys.argv[2])
d["memoryMiB"] = int(sys.argv[3])
json.dump(d, sys.stdout)
PY
  code=$(curl -s -m 30 --unix-socket "$SOCK" -X POST http://localhost/settings \
           -H 'Content-Type: application/json' --data-binary @/tmp/dd-settings-after.json \
           -o /tmp/dd-settings-reply.txt -w '%{http_code}')
  echo "  POST /settings -> $code"
  if [ "$code" != "200" ] && [ "$code" != "204" ]; then
    echo "  FAILED; previous settings kept. Reply:"; head -c 400 /tmp/dd-settings-reply.txt | sed 's/^/    /'
    echo "  (the old values are saved in /tmp/dd-settings-before.json)"
    return 1
  fi
  echo "  waiting for the VM"
  for i in $(seq 1 60); do sleep 2; (need_docker) >/dev/null 2>&1 && break; done
  vm_settings | python3 -c 'import json,sys; d=json.load(sys.stdin); print("  now: cpus=%s memoryMiB=%s" % (d["cpus"], d["memoryMiB"]))'

  echo "  bringing the cluster back"
  docker compose up -d >/dev/null 2>&1
  wait_for_brokers >/dev/null && echo "  brokers back" || echo "  WARNING: brokers did not come back"
  ./elect.sh >/dev/null 2>&1 || true
  [ "$had_load" = "1" ] && { ./load.sh >/dev/null 2>&1 || true; echo "  load generators back"; }
  [ "$had_cc" = "1" ] && echo "  NOTE: Cruise Control is NOT restarted; run ./start-cc.sh (or pr1/cc.sh pr)"
}

case "${1:-}" in
  "")  status ;;
  1)   cap_containers; status ;;
  2)   cap_vm ;;
  3)   ./stop-load.sh ;;
  4)   uncap_containers; status ;;
  *)   echo "usage: ./limits.sh [1|2|3|4]   (no argument = status)"; exit 1 ;;
esac
