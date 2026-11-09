#!/usr/bin/env bash
# Put back the prdemote rig's leftover throttles that the #15 gaps batch (2026-11-06) removed for its runs -- the exact values saved in
# runs/prdemote-throttles-before-20261106.json: follower rate 0 on brokers 2 and 3, and the follower throttled-replica lists of
# lab-prdemote-pace / lab-prdemote-urp. (The rig's lagging followers had already caught up before; ./prdemote/run.sh 1 rebuilds it.)
. "$(dirname "$0")/../lib.sh"
for b in 2 3; do
  K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-name "$b" --alter --add-config follower.replication.throttled.rate=0
done
K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type topics --entity-name lab-prdemote-pace --alter --add-config 'follower.replication.throttled.replicas=[0:3,1:2]'
K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type topics --entity-name lab-prdemote-urp --alter --add-config 'follower.replication.throttled.replicas=[1:3,2:3,3:3,3:2]'
python3 "$LAB/pr25/throttles.py"
