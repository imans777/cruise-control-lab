#!/usr/bin/env bash
# Restart :9090 on the experiment-all build ($BUILDS_DIR/cc-ea-lab) for testing the experiment-all UI: the pr29 cell plus
# pr29/overlays/overlay-pr29-ui.properties (the I/O goal in intra.broker.goals ahead of usage, MinTopicLeadersPerBrokerGoal
# selectable with topics.with.min.leaders.per.broker=(?!__).*).
#   ./experiment-all/ui-cc.sh
cd "$(dirname "$0")/.."
OVERLAY_SRC=pr29/overlays/overlay-pr29-ui.properties EA_REPO="$BUILDS_DIR/cc-ea-lab" EA_REPLACES="$BUILDS_DIR/cc-pr29" exec ./pr29/cc.sh pr
