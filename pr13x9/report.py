#!/usr/bin/env python3
"""One row per PR #13 x PR #9 run: what completed, how long it took, and what broker 3's NIC carried.

    ./pr13x9/report.py                     every run in pr13x9/runs/
    ./pr13x9/report.py converge-p9-409600  the runs whose name contains the argument

Broker 3's inbound is measured only while the execution ran: from the first throttle the executor set to
the last completion, or to the --stop-after stop if the movements had not finished (after a stop, the
upstream executor removes the throttles and an unfinished movement can complete unthrottled -- that burst is
not the arm's doing). Broker 3 is declared at NW_IN 3500 KB/s = 3.42 MB/s; the adjuster targets 0.8 of it.
"""
import glob
import os
import re
import sys

RUNS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "runs")
CAP = 3500 / 1024.0


def secs(hms):
    h, m, s = (int(x) for x in hms.split(":"))
    return h * 3600 + m * 60 + s


def rate_mb(tok):
    if tok in ("-", ""):
        return 0.0
    v = float(tok[:-1])
    return v / 1024.0 if tok.endswith("K") else v


def one(out_path):
    name = os.path.basename(out_path)[:-4]
    tag = name.replace("rerun-", "")
    text = open(out_path).read()
    tl_path = os.path.join(RUNS, "exec", tag + "-timeline.txt")
    nic_path = os.path.join(RUNS, "exec", tag + "-nic.txt")
    if not os.path.exists(tl_path):
        return None
    tl = open(tl_path).read()
    m = re.search(r"-- (\d\d:\d\d:\d\d) INFO Setting a rebalance throttle", tl)
    if not m:
        return None
    start = secs(m.group(1))
    m = re.search(r"STOPPED at (\d+)s", tl)
    stop = start + int(m.group(1)) if m else None
    total = re.search(r"Optimization has (\d+) inter-broker", text)
    total = int(total.group(1)) if total else 0
    done_times = []
    for t, d in re.findall(r"^\s+(\d\d:\d\d:\d\d)\s+(\d+)/\d+\s*$", text, re.M):
        if stop is None or secs(t) < stop:
            done_times.append((secs(t), int(d)))
    done = max([d for _, d in done_times], default=0)
    end = max([t for t, _ in done_times], default=None) if done == total else stop
    adm = [int(n) for n in re.findall(r"^\s+\d\d:\d\d:\d\d\s+(\d+)\s*$", text.split("movements completed")[0], re.M)]
    esc = len(re.findall(r"^\s+\d\d:\d\d:\d\d\s+hot-\d+\s+\d+ -> \d+", text, re.M))
    b3 = re.search(r"^\s+b3: (.*)$", tl, re.M)
    peak_f = 0.0
    if b3:
        for lf in re.findall(r"\d+s ([0-9.]+[MK]|-)/([0-9.]+[MK]|-)", b3.group(1)):
            peak_f = max(peak_f, rate_mb(lf[1]))
    f_samples = []
    for t, f in re.findall(r"^\s+(\d+)s\s+\S+\s+\S+\s+\|.*?b3 (?:[0-9.]+[MK]|-)/([0-9.]+[MK]|-)", tl, re.M):
        if end is None or start + int(t) <= end:
            f_samples.append(rate_mb(f))
    f_mean = "%.1f" % (sum(f_samples) / len(f_samples)) if f_samples else "-"
    vals = []
    if os.path.exists(nic_path) and end:
        for line in open(nic_path):
            p = line.split()
            if len(p) == 18 and re.match(r"\d\d:\d\d:\d\d", p[0]) and start <= secs(p[0]) <= end:
                vals.append(float(p[15]))
    vals.sort()
    cap = 100000 / 1024.0 if "-mixed-" in name else CAP
    stats = ("%.2f / %.2f / %.2f" % (sum(vals) / len(vals), vals[min(len(vals) - 1, int(0.95 * len(vals)))], vals[-1])
             if vals else "-")
    over = "%d%%" % (100 * sum(v > cap for v in vals) / len(vals)) if vals else "-"
    above = "%d%%" % (100 * sum(v > 0.8 * cap for v in vals) / len(vals)) if vals else "-"
    if done == total and end:
        outcome = "%d/%d in %d s" % (done, total, end - start)
    elif stop:
        outcome = "%d/%d, stopped at %d s" % (done, total, stop - start)
    else:
        outcome = "%d/%d (no summary)" % (done, total)
    return [name, outcome, "max %d" % max(adm, default=0), "%s / %.1f" % (f_mean, peak_f), stats, above, over, str(esc)]


def main():
    flt = sys.argv[1] if len(sys.argv) > 1 else ""
    rows = [one(p) for p in sorted(glob.glob(os.path.join(RUNS, "*.out")))
            if flt in p and "phases" not in p and re.search(r"-\d+\.out$", p)]
    rows = [r for r in rows if r]
    hdr = ["run", "moves done", "started per call", "b3 F throttle mean / peak (MB/s)", "b3 in mean/p95/max (MB/s)",
           "> 0.8 target", "> capacity", "escalations"]
    print("| " + " | ".join(hdr) + " |")
    print("|" + "---|" * len(hdr))
    for r in rows:
        print("| " + " | ".join(r) + " |")


if __name__ == "__main__":
    main()
