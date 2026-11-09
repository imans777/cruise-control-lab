#!/usr/bin/env bash
# Read-only health snapshot. Runs no rebalance.
. "$(dirname "$0")/lib.sh"

hr; echo "containers"
docker ps --filter name=cclab- --format '{{.Names}}\t{{.Status}}' || true

hr; echo "disk usage"
du -sh b1 b2 b3 2>/dev/null

hr; echo "Cruise Control load monitor"
if curl -sf "$CC/state?substates=monitor&json=true" -o /tmp/cclab-state.json; then
  python3 - /tmp/cclab-state.json <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))['MonitorState']
for k in ('state', 'numMonitoredWindows', 'numValidPartitions', 'numTotalPartitions',
          'monitoringCoveragePct', 'numFlawedPartitions', 'reasonOfLatestPauseOrResume'):
    if k in s:
        print(f"  {k}: {s[k]}")
w = s.get('numMonitoredWindows', 0)
print()
if w >= 5:
    print("  windows READY -- but rates are averages over all retained windows,")
    print("  so give it 5-8 min after ./load.sh and confirm with ./diskio.sh")
else:
    print(f"  NOT READY: {w}/5 monitored windows")
PY
else
  echo "  not reachable on $CC -- start it with ./start-cc.sh"
fi

hr; echo "log dirs per broker"
# Write to a file first: `python3 - <<EOF` takes its script from stdin, so a
# pipe into it would be swallowed.
K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 > reassign/logdirs.json
python3 - reassign/logdirs.json <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
for b in sorted(d['brokers'], key=lambda x: x['broker']):
    for ld in sorted(b['logDirs'], key=lambda x: x['logDir']):
        live = [p for p in ld['partitions'] if not p.get('isFuture')]
        fut = [p for p in ld['partitions'] if p.get('isFuture')]
        mb = sum(p['size'] for p in live) / 1048576
        err = ld.get('error') or 'ok'
        extra = f"  ({len(fut)} pending move(s))" if fut else ""
        print(f"  broker {b['broker']}  {ld['logDir']:<22} {len(live):3d} replicas  "
              f"{mb:9.1f} MB  {err}{extra}")
PY

hr; echo "placement vs plan/placement.py"
python3 plan/placement.py verify reassign/logdirs.json || true

hr; echo "leadership vs plan/placement.py"
# Topic names come from the active profile -- never hardcode them, or switching
# PROFILE silently breaks this (a missing --topic makes kafka-topics.sh exit
# non-zero, and errexit then kills the caller with no output).
: > reassign/describe.txt
for t in $(python3 plan/placement.py topics | awk '{print $1}'); do
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$t" >> reassign/describe.txt
done
python3 plan/placement.py leaders reassign/describe.txt || true
hr
