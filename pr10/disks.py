#!/usr/bin/env python3
"""Per-log-dir DISK(MB) before and after, from two rebalance responses.

    python3 pr10/disks.py <fileA> <fileB> [labelA] [labelB]

Both the base build and the PR build print a "Current load" and a "Cluster load
after rebalance" table with one row per log dir, so the resulting LAYOUT can be
compared even though neither build names a log dir in the proposals themselves
(ExecutionProposal renders replicas through brokerId() only -- see HARNESS.md).
That makes these tables the only in-response place where an intra-broker plan's
effect on individual disks is visible on this build.

Each table must be cut at its own end: scanning to the end of the body instead
silently overwrites the "before" rows with the "after" ones, and then every disk
looks unchanged.
"""
import json
import os
import re
import sys

BEFORE, AFTER = "Current load", "Cluster load after rebalance"


def tables(path):
    txt = open(path).read()
    out = {}
    for name in (BEFORE, AFTER):
        i = txt.find(name + ":")
        if i < 0:
            continue
        # Start after the table's own HOST header: the section title is itself
        # followed by a blank run, so cutting on the first one finds the title's.
        hdr = txt.find("LEADERS/REPLICAS", i)
        seg = txt[hdr:]
        end = seg.find("\n\n\n")                      # the blank run before the next section
        rows, broker = {}, None
        for ln in (seg[:end] if end > 0 else seg).splitlines():
            m = re.match(r"\s*localhost,\s+(\d+),", ln)
            if m:
                broker = int(m.group(1))
                continue
            m = re.search(r"(/var/lib/kafka/d\d),\s+([\d.]+)/[\d.]+,.*?(\d+)/(\d+)\s*$", ln)
            if m and broker:
                rows[(broker, m.group(1)[-2:])] = (float(m.group(2)), int(m.group(4)))
        out[name] = rows
    return out


def capacities():
    """Per-disk declared capacity, from whatever capacity file the live config names.

    This matters whenever the capacities are not uniform (pr10/capacity-swap.json):
    the goal's band is on utilization/CAPACITY, so a band computed from MB alone
    marks the wrong disks as in or out of it -- which is how b2/d2 first read as
    "inside the band before, below it after" when in percentage terms it had been
    below the band all along.
    """
    path = None
    for ln in open("cc/cruisecontrol-lab.properties"):
        if ln.startswith("capacity.config.file="):
            path = ln.split("=", 1)[1].strip()
    caps = {}
    for e in json.load(open(path))["brokerCapacities"]:
        if str(e["brokerId"]) == "-1":
            continue
        for d, v in e["capacity"]["DISK"].items():
            caps[(int(e["brokerId"]), d[-2:])] = float(v)
    return caps


def band(rows, thr, caps):
    """The goal's own band per broker, as MB per disk: pct band x that disk's capacity."""
    out = {}
    for b in sorted({k[0] for k in rows}):
        used = sum(v[0] for k, v in rows.items() if k[0] == b)
        # Only the disks that appear in the table, i.e. the ALIVE ones: a failed log dir
        # renders as "DEAD/ DEAD" and is not parsed, and the goal excludes it from the
        # average too (GoalUtils.averageDiskUtilizationPercentage skips !isAlive()).
        # Summing the capacity file instead would widen the band by the dead disk.
        cap = sum(v for k, v in caps.items() if k[0] == b and k in rows)
        avg = used / cap                                   # a FRACTION of capacity
        lo, hi = avg * (1 - (thr - 1) * 0.9), avg * (1 + (thr - 1) * 0.9)
        for k in (k for k in rows if k[0] == b):
            out[k] = (lo * caps[k], hi * caps[k])          # back to MB, per disk
    return out


def main(fa, fb, la="A", lb="B"):
    a, b = tables(fa), tables(fb)
    # The threshold belongs to the RUN, not to whatever CC is configured with now:
    # pr10/runs/<side>-thr<x>/ is written by measure.py from the live merged config
    # at the time of the run, so take it from the path.
    thr = None
    sm = os.path.join(os.path.dirname(fa), "summary.json")
    if os.path.exists(sm):                             # what measure.py recorded for THIS cell
        thr = float(json.load(open(sm))["threshold"])
    if thr is None:
        m = re.search(r"-thr([\d.]+)/", fa)
        if m:
            thr = float(m.group(1))
    if thr is None:                                    # last resort: the live merged config,
        for ln in open("cc/cruisecontrol-lab.properties"):   # LAST definition, as Properties does
            if ln.startswith("disk.balance.threshold="):
                thr = float(ln.split("=", 1)[1])
    caps = capacities()
    bands = band(a[BEFORE], thr, caps)
    print(f"disk.balance.threshold={thr}   band = brokerUtil% x (1 +/- (thr-1)x0.9), "
          f"shown in MB of each disk's own capacity")
    print(f"\n{'disk':>18} | {'before':>17} | {la+' after':>17} | {lb+' after':>17} |   delta")
    for k in sorted(a[BEFORE]):
        lo, hi = bands[k]
        cells = []
        for t in (a[BEFORE], a[AFTER], b[AFTER]):
            mb, n = t[k]
            mark = "  " if lo <= mb <= hi else ("^^" if mb > hi else "vv")
            cells.append(f"{mb:9.1f} n={n:<2}{mark}")
        d = b[AFTER][k][0] - a[AFTER][k][0]
        print(f"  b{k[0]}/{k[1]} cap{caps[k]:6.0f} | " + " | ".join(cells)
              + f" | {d:+8.1f}" + ("  <==" if abs(d) > 1 else ""))
    print("\n  ^^ above the band   vv below the band   (blank = inside)")


if __name__ == "__main__":
    main(*sys.argv[1:])
