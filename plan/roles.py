#!/usr/bin/env python3
"""Summarise a ./diskio.sh report by LEADER placement per disk.

Why this exists: after an intra-broker rebalance there is no way to ask Cruise
Control how I/O ended up distributed across a broker's disks. Its load tables
carry NW_IN/NW_OUT per BROKER but only DISK(MB) per log dir, and
ExecutionProposal renders replicas through brokerId() alone, so an intra-broker
move prints "[1, 3] -> [1, 3]" with no log dir anywhere. The only way to see it
is to execute and read the live placement back.

A leader carries (2 + groups) x P of modelled disk I/O against a follower's P, so
two leaders of a HIGH-RATE topic sharing a disk is the signature of a rebalance
that balanced bytes while ignoring I/O.

Counting every leader would be wrong: a profile can carry topics with no traffic
at all (the "stacked" profile's `big` is pure space ballast at RF=3), and their
leaders cost ~0 I/O. So leaders are counted PER TOPIC, and the headline number
counts only the topic whose leaders actually carry I/O.
"""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def hot_topic():
    """The topic whose leader carries the most modelled I/O, from the profile."""
    try:
        from placement import TOPICS, PLACEMENT, replica_io
        best, name = -1.0, None
        for t, parts in PLACEMENT.items():
            io = replica_io(t, True, len(parts[0]), 1.0)
            if io > best:
                best, name = io, t
        return name, best
    except Exception:
        return None, 0.0


def parse(path):
    brokers = []
    for ln in open(path):
        m = re.match(r"broker (\d+):.*I/O avg\s+([0-9.]+)\s+limits \[\s*([0-9.]+),\s*([0-9.]+)\]", ln)
        if m:
            brokers.append({"broker": int(m.group(1)), "lo": float(m.group(3)),
                            "hi": float(m.group(4)), "disks": []})
            continue
        m = re.match(r"\s+(d\d)\s+I/O\s+([0-9.]+)\s+(\S+)\s+space\s+([0-9.]+)\s+(\S+)\s+n=\s*(\d+)\s+(.*)", ln)
        if m and brokers:
            per = {}
            for r in m.group(7).split():
                mm = re.match(r"(.+)-\d+\((L|F)\)$", r)
                if not mm:
                    continue
                per.setdefault(mm.group(1), {"L": 0, "F": 0})[mm.group(2)] += 1
            brokers[-1]["disks"].append({
                "disk": m.group(1), "io": float(m.group(2)), "io_flag": m.group(3),
                "space": float(m.group(4)), "space_flag": m.group(5), "per": per})
    return brokers


def main(path, label):
    bs = parse(path)
    if not bs:
        print(f"  (could not parse {path})")
        return
    hot, hot_io = hot_topic()
    print(f"  LEADER PLACEMENT PER DISK  [{label}]")
    if hot:
        print(f"  counting leaders of '{hot}' (leader I/O ~{hot_io:.0f} KB/s); "
              f"leaders of zero-traffic topics are shown but not counted")
    stacked = out_io = out_sp = 0
    for b in bs:
        hotl = [d["per"].get(hot, {}).get("L", 0) for d in b["disks"]]
        stacked += sum(1 for c in hotl if c >= 2)
        print(f"    broker {b['broker']}  I/O band [{b['lo']:.0f}, {b['hi']:.0f}]   "
              f"'{hot}' leaders per disk {tuple(hotl)}")
        for d in b["disks"]:
            mix = " ".join(f"{t}:L{v['L']}/F{v['F']}" for t, v in sorted(d["per"].items()) if v["L"] or v["F"])
            n = d["per"].get(hot, {}).get("L", 0)
            tag = f"<== {n} '{hot}' LEADERS" if n >= 2 else ""
            print(f"      {d['disk']}  I/O {d['io']:8.0f} {d['io_flag']:<5} "
                  f"space {d['space']:7.0f} {d['space_flag']:<5} {mix:<34} {tag}")
            if d["io_flag"] != "ok":
                out_io += 1
            if d["space_flag"] != "ok":
                out_sp += 1
    print(f"    => disks with 2+ '{hot}' leaders: {stacked}   "
          f"outside I/O band: {out_io}   outside space band: {out_sp}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "run")
