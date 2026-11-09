#!/usr/bin/env bash
# Where the disk is going, across every sink this lab can grow.
#
#   ./disk.sh            report
#   ./disk.sh --prune    delete log files (and rolled logs) everywhere below
#
# Written after a run filled 30 GB of logs in ten hours without anyone noticing,
# because CC's log4j config hardcodes a RELATIVE ./logs and the launcher cd's to
# the repo -- so the files grew in the worktree, not in this (visible) lab dir.
. "$(dirname "$0")/lib.sh"

PRUNE=0; [ "${1:-}" = "--prune" ] && PRUNE=1

hr; echo "FREE SPACE"
df -h "$LAB" | awk 'NR==1||NR==2'

hr; echo "LAB DATA  (the scenario itself; capped by per-topic retention.bytes)"
if [ -d "$LAB/b1" ]; then
  for b in b1 b2 b3; do
    printf '  %-4s %8s   ' "$b" "$(du -sh "$LAB/$b" 2>/dev/null | cut -f1)"
    for d in $(disk_list); do printf '%s=%-7s ' "$d" "$(du -sh "$LAB/$b/$d" 2>/dev/null | cut -f1)"; done
    echo
  done
  # du -k, not du -sh: summing "16K" and "5.3G" as bare numbers printed "48G"
  # for three empty directories.
  echo "  total $(du -sk "$LAB"/b1 "$LAB"/b2 "$LAB"/b3 2>/dev/null \
         | awk '{s+=$1} END{printf "%.1f GB", s/1048576}')"
else
  echo "  (no broker dirs yet -- run ./setup.sh)"
fi

hr; echo "LOG SINKS"
# Every directory Cruise Control might write to: the lab dir (where our log4j
# config points) and both repo worktrees (where the SHIPPED config points).
for d in "$LAB/logs" "$REPO_PR/logs" "$REPO_MAIN/logs"; do
  [ -d "$d" ] || continue
  sz=$(du -sh "$d" 2>/dev/null | cut -f1)
  tag=""
  case "$d" in "$LAB/logs") tag="  <- ours, capped at ~100 MB" ;;
               *) tag="  <- SHIPPED log4j writes here, UNCAPPED" ;; esac
  printf '  %-56s %8s%s\n' "$d" "$sz" "$tag"
  find "$d" -maxdepth 1 -type f -size +50M -exec ls -lh {} \; 2>/dev/null \
    | awk '{printf "       !! %s  %s\n", $5, $9}'
  if [ "$PRUNE" = "1" ]; then
    rm -f "$d"/kafkacruisecontrol*.log "$d"/kafkacruisecontrol*.log.* "$d"/*.out "$d"/cc-*.log
    echo "       pruned -> $(du -sh "$d" 2>/dev/null | cut -f1)"
  fi
done

hr; echo "DOCKER"
# Container stdout goes to json-file logs inside Docker.raw, which macOS never
# shrinks. compose + load.sh cap these at 10m x 2 per container.
raw=$(ls -lh ~/Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw 2>/dev/null | awk '{print $5}')
[ -n "$raw" ] && echo "  Docker.raw (apparent):           $raw"
du -h -d0 ~/Library/Containers/com.docker.docker/Data/vms/0/data/Docker.raw 2>/dev/null \
  | awk '{printf "  Docker.raw (actual on disk):     %s\n", $1}'
n=$(docker ps -aq --filter name=cclab | wc -l | tr -d ' ')
echo "  cclab containers:                $n"
if [ "$n" != "0" ]; then
  docker ps -aq --filter name=cclab | while read -r id; do
    f=$(docker inspect --format '{{.LogPath}}' "$id" 2>/dev/null)
    nm=$(docker inspect --format '{{.Name}}' "$id" 2>/dev/null | tr -d /)
    # LogPath is a path inside the Docker VM, so ask the VM for the size.
    # LogPath is a path inside the Docker VM, so ask the VM for the size.
    sz=$(docker run --rm -v /var/lib/docker:/vm:ro "$IMG" \
           sh -c "du -sk '/vm/${f#/var/lib/docker/}' 2>/dev/null | cut -f1" 2>/dev/null | tr -dc '0-9')
    printf '    %-22s %s KB\n' "$nm" "${sz:-0}"
  done
fi

hr; echo "DELETED-BUT-HELD FILES"
# The trap that cost 39 GB on 2026-10-12: Docker Desktop's VM
# (com.apple.Virtualization.VirtualMachine) keeps virtiofs handles on the
# bind-mounted segment files. Deleting them on the host -- ./stop.sh --wipe, or
# Kafka's own retention -- does NOT return the space while the VM holds the
# inode, and `du` shows the directory as empty, so nothing points at the cause.
# Quitting Docker Desktop releases it all at once.
lsof +L1 2>/dev/null | awk -v lab="$LAB" '$0 ~ lab {n++; s+=$(NF-3)}
  END{ if (n) printf "  %d deleted file(s) still open, %.2f GB UNRECLAIMED\n     -> quit Docker Desktop to release it\n", n, s/1073741824;
       else print "  none" }'

hr
free_gb=$(free_gb "$LAB")
echo "free: ${free_gb} GB"
if [ "$free_gb" -lt 8 ]; then
  echo "WARNING: under 8 GB free. ./start-cc.sh will refuse to start."
  echo "         ./disk.sh --prune  reclaims the log sinks above."
fi
