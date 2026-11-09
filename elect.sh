#!/usr/bin/env bash
# Restore preferred leadership and verify it against plan/placement.py.
#
# Leadership matters as much as log-dir placement: broker 1 is a hotspot only
# because it holds the hot LEADERS (a follower contributes NW_IN but no NW_OUT).
# Any broker restart fails leadership over, and it does not come back until
# leader.imbalance.check.interval.seconds elapses -- so run this after one.
. "$(dirname "$0")/lib.sh"
need_docker

K kafka-leader-election.sh --bootstrap-server kafka1:9092 \
  --election-type preferred --all-topic-partitions 2>&1 \
  | grep -vE 'Valid replica already elected|^$' | tail -3 || true

# Topic names come from the active profile -- never hardcode them, or switching
# PROFILE silently breaks this (a missing --topic makes kafka-topics.sh exit
# non-zero, and errexit then kills the caller with no output).
: > reassign/describe.txt
for t in $(python3 plan/placement.py topics | awk '{print $1}'); do
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$t" >> reassign/describe.txt
done
python3 plan/placement.py leaders reassign/describe.txt
