#!/usr/bin/env bash
# Walk the PR #10 A/B grid: for each side and each disk.balance.threshold,
# restart Cruise Control, wait for the cluster model, and take N dry runs.
#
#   ./pr10/sweep.sh                      # both sides, the three default thresholds
#   SIDES="pr" THRS="1.2" ./pr10/sweep.sh
#
# The thresholds are chosen, not swept blindly -- each answers a different
# question on THIS cluster (3 brokers x 4 disks, 3 big ~554 MB + 6 hot ~64 MB +
# immovable internal replicas per broker, per-disk mean ~523 MB):
#
#   1.0  band is a single point, so NO layout is balanced and no move or swap is
#        ever acceptable: all 12 disks reach the swap phase. The maximum dose of
#        the bug, and the cleanest slope point.
#   1.1  the shipped default. The move phase fixes the big outliers; the disks it
#        cannot fix still reach the swap phase. The realistic case, and the one
#        issue #2373 was reported against.
#   1.4  a balanced layout EXISTS and plain moves reach it, so no disk reaches the
#        swap phase at all. This is the CONTROL: base and PR must agree here, which
#        is what rules out "the PR changed the optimizer's behaviour in general".
. "$(dirname "$0")/../lib.sh"

SIDES="${SIDES:-base pr}"
THRS="${THRS:-1.0 1.1 1.4}"
RUNS="${RUNS:-5}"

for side in $SIDES; do
  for thr in $THRS; do
    hr
    ./pr10/cc.sh "$side" "$thr" "${LEVEL:-debug}" || exit 1
    # Warm-up is ~75 s here: NoopSampleStore means the whole
    # num.partition.metrics.windows * partition.metrics.window.ms floor is paid
    # again after every restart, and measure.py refuses to run against a model
    # that is not populated.
    python3 pr10/measure.py "$RUNS" || exit 1
  done
done
hr
echo "grid done; compare with: python3 pr10/compare.py"
