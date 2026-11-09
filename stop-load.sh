#!/usr/bin/env bash
# Stop only the producer/consumer containers; leaves the cluster running.
. "$(dirname "$0")/lib.sh"
ids=$(docker ps -aq --filter 'name=cclab-prod-' --filter 'name=cclab-cons-')
[ -n "$ids" ] && docker rm -f $ids >/dev/null && echo "load containers removed" || echo "no load containers"
