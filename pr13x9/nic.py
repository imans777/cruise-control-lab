#!/usr/bin/env python3
"""Sample every broker container's NIC and print its real inbound/outbound rate.

    ./pr13x9/nic.py --interval 3            until SIGTERM / Ctrl-C, then a summary

Reads /sys/class/net/eth0/statistics/{rx,tx}_bytes inside cclab-kafka1..3 -- the bytes that
really crossed each broker's network interface (produce, replication, reassignment, consumer
fetches), independent of what Kafka or Cruise Control report. One row per sample:

    18:02:11  b1 in 3.1 out 6.0 | b2 in 3.3 out 5.9 | b3 in 7.8 out 0.4   (MB/s)

The summary gives mean / 95th percentile / max per broker and direction.
"""
import signal
import subprocess
import sys
import time

BROKERS = (1, 2, 3)
MB = 1048576.0


def arg(name, default=None, cast=str):
    if name in sys.argv:
        return cast(sys.argv[sys.argv.index(name) + 1])
    return default


def counters():
    out = {}
    for b in BROKERS:
        try:
            raw = subprocess.run(["docker", "exec", f"cclab-kafka{b}", "cat", "/sys/class/net/eth0/statistics/rx_bytes",
                                  "/sys/class/net/eth0/statistics/tx_bytes"], capture_output=True, text=True, timeout=10).stdout.split()
            out[b] = (int(raw[0]), int(raw[1]))
        except Exception:
            out[b] = None
    return out, time.time()


def summary(samples):
    print("  NIC summary (MB/s) over %d samples:" % len(samples))
    for b in BROKERS:
        for d, name in ((0, "in"), (1, "out")):
            v = sorted(s[b][d] for s in samples if s.get(b))
            if not v:
                continue
            p95 = v[min(len(v) - 1, int(0.95 * len(v)))]
            print("    b%d %-3s mean %5.2f  p95 %5.2f  max %5.2f" % (b, name, sum(v) / len(v), p95, v[-1]))
    sys.stdout.flush()


def main():
    interval = arg("--interval", 3.0, float)
    samples = []
    stop = []
    signal.signal(signal.SIGTERM, lambda *a: stop.append(1))
    signal.signal(signal.SIGINT, lambda *a: stop.append(1))
    prev, t0 = counters()
    while not stop:
        time.sleep(interval)
        cur, t1 = counters()
        dt = t1 - t0
        row = {}
        cells = []
        for b in BROKERS:
            if prev.get(b) and cur.get(b):
                rin = (cur[b][0] - prev[b][0]) / dt / MB
                rout = (cur[b][1] - prev[b][1]) / dt / MB
                row[b] = (rin, rout)
                cells.append("b%d in %5.2f out %5.2f" % (b, rin, rout))
            else:
                cells.append("b%d   ?" % b)
        samples.append(row)
        print(time.strftime("%H:%M:%S"), " | ".join(cells))
        sys.stdout.flush()
        prev, t0 = cur, t1
    summary(samples)


if __name__ == "__main__":
    main()
