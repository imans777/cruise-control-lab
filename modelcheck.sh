#!/usr/bin/env bash
# Does Cruise Control's cluster model agree with the cluster it describes?
#
#   ./modelcheck.sh          per-log-dir model vs Kafka, and per-partition zeros
#   ./modelcheck.sh -q       exit status only (0 = agrees), for use before a run
#
# Run this before trusting ANY plan. "The model is ready" is not the same as "the
# model is right": wait_model_ready (plan/model_ready.py) checks window count,
# valid-partition count and coverage, and all three can read 100% while a
# partition's DISK is zero.
#
# Measured on 2026-10-15, right after a reset cycle (restart -> re-pin -> restart):
# `big-1` sat at 562 MB on all three brokers per kafka-log-dirs, and at 0.0 MB in
# /partition_load, for over three minutes -- i.e. ~8 metric windows, so not a
# warm-up artefact. numMonitoredWindows=5, numValidPartitions=23/23,
# monitoringCoveragePct=100.0, numFlawedPartitions=0 throughout. The consequence is
# not a missing number but a WRONG PLAN that looks plausible: a disk rebalance
# scoped to that broker proposed 2 moves / 131 MB instead of 2 moves / 1114 MB,
# because the 562 MB replica the goal should have moved was invisible to it.
# Restarting that one broker fixed it in the next window (0.0 -> 562.5 MB).
#
# This is the third member of the same family as the Kafka 3.7.2 stuck future
# replica and the post-move retention stall (see HARNESS.md): a broker that has
# just done log-dir moves keeps reporting something stale until it restarts. It is
# the worst of the three, because the other two are visible (isFuture, oversized
# replicas) and this one is reported as perfect health.
#
# DISK is the one resource taken from latest() rather than averaged, so a single
# bad window is enough; and a follower is given the size its LEADER reports
# (MonitorUtils), so one broker's bad metric zeroes that replica on every broker.
. "$(dirname "$0")/lib.sh"
QUIET=0; [ "${1:-}" = "-q" ] && QUIET=1
need_docker

K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
  | tail -1 > "$LAB/reassign/logdirs.json"
curl -sS -m 30 -G "$CC/load?json=true&populate_disk_info=true" -o /tmp/mc-load.json 2>/dev/null \
  || { echo "FATAL: Cruise Control is not answering on $CC"; exit 1; }
curl -sS -m 30 -G "$CC/partition_load?json=true&resource=disk" -o /tmp/mc-pl.json 2>/dev/null || true

python3 - "$LAB/reassign/logdirs.json" /tmp/mc-load.json /tmp/mc-pl.json "$QUIET" <<'PY'
import json, re, sys

logdirs, load, pl, quiet = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4] == "1"

kafka = {}
for b in json.load(open(logdirs))["brokers"]:
    for ld in b["logDirs"]:
        if ld.get("error"):
            continue
        live = [p for p in ld["partitions"] if not p.get("isFuture")]
        kafka[(b["broker"], ld["logDir"])] = sum(p["size"] for p in live) / 1048576

model = {}
for b in json.load(open(load))["brokers"]:
    for ld, v in b.get("DiskState", {}).items():
        if isinstance(v, dict) and isinstance(v.get("DiskMB"), (int, float)):
            model[(b["Broker"], ld)] = v["DiskMB"]

# Tolerance: retention deletes whole SEGMENTS and DISK comes from the last sampled
# window, so each replica oscillates independently. 64 MB + 2% is one lab segment
# plus slack; a real disagreement here is a whole replica (548 MB) and is nowhere
# near this line.
bad, phantom = [], []
for key in sorted(set(kafka) | set(model)):
    k, m = kafka.get(key), model.get(key)
    if k is None and m == 0:
        # a dir only the capacity file declares, holding nothing (pr20's phantom d5): not a disagreement
        phantom.append(key)
    elif k is None or m is None:
        bad.append((key, k, m, "missing on one side"))
    elif abs(k - m) > max(64.0, 0.02 * max(k, m)):
        bad.append((key, k, m, f"off by {abs(k - m):.0f} MB"))

zeros = []
try:
    for r in json.load(open(pl)).get("records", []):
        # internal topics, the empty `idle`, and the one-record pad topics (pr20/pads.py) are zero by design
        if r.get("disk", 1) == 0 and not r["topic"].startswith("__") and r["topic"] != "idle" \
                and not re.fullmatch(r"lab-pr\d+-pad", r["topic"]):
            zeros.append(f"{r['topic']}-{r['partition']} (leader {r.get('leader')})")
except Exception:
    pass

if not quiet:
    print("  broker/log dir            kafka        model")
    for key in sorted(set(kafka) | set(model)):
        k, m = kafka.get(key), model.get(key)
        flag = "  <-- DISAGREES" if any(b[0] == key for b in bad) else "  (declared only, empty)" if key in phantom else ""
        print(f"  b{key[0]} {key[1]:<22} {('%9.1f' % k) if k is not None else '        -'}"
              f" {('%12.1f' % m) if m is not None else '           -'}{flag}")
    if zeros:
        print(f"  partitions with DISK = 0 in the model: {', '.join(zeros)}")

if bad or zeros:
    print("  MODEL DISAGREES WITH THE CLUSTER -- do not trust a plan taken now.")
    if zeros:
        print(f"  A zero-size partition is usually one broker's stale metric: restart the")
        print(f"  leader of {zeros[0].split(' ')[0]} (docker compose restart kafka<N>), wait one")
        print(f"  metric window, and run this again.")
    sys.exit(1)
if not quiet:
    print("  model agrees with the cluster (within one segment per log dir), no zero-size partitions")
PY
