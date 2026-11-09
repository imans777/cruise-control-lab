#!/usr/bin/env python3
"""Per-log-dir sizes, and "has the cluster stopped moving?".

    python3 pr10/sizes.py          one line: b1/d1=0 b1/d2=426375168 ...  (bytes)
    python3 pr10/sizes.py wait     poll until every log dir has settled, then exit 0

The scenarios decided by a few MB need the cluster frozen: `hot` replicas move by
more than their own margin while the producers run, because retention deletes whole
SEGMENTS, and the band is derived from the broker average (pr10/README.md, "The
drift trap").

`wait` tolerates TOLERANCE_MB of movement per log dir rather than demanding two
identical reads, and that is not laziness -- an exact test can never pass here.
Cruise Control's own metrics reporter writes to `__CruiseControlMetrics` every
`cruise.control.metrics.reporter.metrics.reporting.interval.ms` (10 s in the lab),
so the four log dirs holding its replicas grow forever while CC is up: measured at
**+0.005 MB per 20 s**, about 15 KB/min. That is four orders of magnitude inside the
19.3 MB margin the swap scenario is solved for, while a retention trim -- the thing
actually worth waiting for -- moves a whole 60 MB `hot` segment. 1 MB separates the
two cleanly. Stopping the brokers' reporter is not an option: without it there are no
metric samples and no cluster model at all.
"""
import subprocess
import sys
import time

TOLERANCE_MB = 1.0
INTERVAL_S = 30
MAX_ROUNDS = 12


def sizes():
    import json
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/kafka-log-dirs.sh",
         "--bootstrap-server", "kafka1:9092", "--describe"],
        capture_output=True, text=True, stdin=subprocess.DEVNULL).stdout.strip().splitlines()
    if not out:
        print("FATAL: kafka-log-dirs returned nothing", file=sys.stderr)
        sys.exit(1)
    d = json.loads(out[-1])
    # A failed log dir (./faildisk.sh) reports an error and no replicas. Skip it, so
    # that failing or restoring one is not mistaken for the cluster still settling.
    return {f"b{b['broker']}/{ld['logDir'][-2:]}": sum(p["size"] for p in ld["partitions"])
            for b in sorted(d["brokers"], key=lambda x: x["broker"])
            for ld in sorted(b["logDirs"], key=lambda x: x["logDir"])
            if not ld.get("error")}


def main(cmd):
    if cmd != "wait":
        print(" ".join(f"{k}={v}" for k, v in sizes().items()))
        return 0
    prev = sizes()
    for _ in range(MAX_ROUNDS):
        time.sleep(INTERVAL_S)
        cur = sizes()
        moved = {k: (cur[k] - prev[k]) / 1048576 for k in cur}
        big = {k: v for k, v in moved.items() if abs(v) > TOLERANCE_MB}
        if not big:
            drift = max(abs(v) for v in moved.values())
            print(f"  replica sizes have settled (largest movement {drift:.3f} MB "
                  f"in {INTERVAL_S}s, tolerance {TOLERANCE_MB} MB)")
            return 0
        print("  sizes still settling: "
              + ", ".join(f"{k} {v:+.1f} MB" for k, v in sorted(big.items())))
        prev = cur
    print(f"  WARNING: sizes were still moving after {MAX_ROUNDS * INTERVAL_S}s; "
          f"the numbers below may not be comparable")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "print"))
