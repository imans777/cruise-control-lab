#!/usr/bin/env python3
"""The replicas on each log dir of one broker, straight from Kafka (kafka-log-dirs), and optionally the log dir to remove for
scenario 3: the one holding no `big` replica, with the most `hot` replicas.
  ./pr40/disks.py <broker>            list
  ./pr40/disks.py <broker> --pick     print only the log dir to remove"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "pr3"))
from after_exec import live_placement  # noqa: E402

broker = int(sys.argv[1])
now, future = live_placement()
by_dir = {}
for (b, p), ld in now.items():
    if b == broker:
        by_dir.setdefault(ld, []).append(p)
if "--pick" in sys.argv:
    cands = [ld for ld, ps in by_dir.items() if not any(p.startswith("big-") for p in ps)]
    print(max(cands, key=lambda ld: sum(p.startswith("hot-") for p in by_dir[ld])) if cands else "")
    sys.exit(0)
for ld in sorted(by_dir):
    print(f"   {ld.split('/')[-1]}  {len(by_dir[ld]):2d}  {' '.join(sorted(by_dir[ld]))}")
fut = [f"{p}->{ld.split('/')[-1]}" for (b, p), ld in future.items() if b == broker]
if fut:
    print("   pending future replicas (Kafka 3.7.2 parked moves): " + " ".join(fut))
