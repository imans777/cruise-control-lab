#!/usr/bin/env python3
"""How does Cruise Control's CPU model split a broker's CPU between leaders and followers?

    ./pr13/cpucheck.py [label]

The static CPU model (SamplingUtils#estimateLeaderCpuUtil, the default) gives each
partition's LEADER a share of its broker's measured CPU, weighted by bytes:
0.7 x bytes in, 0.15 x bytes out, and 0.15 x the broker's FOLLOWER bytes in for
the share that is NOT the leaders'. Followers are then charged CPU derived from
their leader's (ModelUtils#getFollowerCpuUtilFromLeaderLoad). The broker's follower
bytes in and replication bytes out are the broker-level REPLICATION_BYTES_IN/OUT
metrics -- always 0 on main (HolderUtils sums per-topic values Kafka never sends),
so leaders absorb the followers' share. This prints, per broker:

  measured   BROKER_CPU_UTIL as reported to __CruiseControlMetrics, averaged
  model      CpuPct in /load (sum of the broker's replicas in the model)
  leaders    sum of the leader CPU of the partitions it leads (/partition_load)
  followers  model - leaders, i.e. the CPU charged to the follower replicas it hosts

Run it on two builds against the same cluster minutes apart and compare.
"""
import json
import os
import subprocess
import sys
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUILDS = os.environ.get("BUILDS_DIR", os.path.join(LAB, "builds"))
CC = "http://localhost:9090/kafkacruisecontrol"
JAVA = os.environ.get("JAVA", "java")   # lib.sh exports it
CP = f"{BUILDS}/cc-pr13/cruise-control/build/dependant-libs/*:{BUILDS}/cc-pr13/cruise-control-metrics-reporter/build/libs/*"


def get(path):
    with urllib.request.urlopen(f"{CC}/{path}", timeout=120) as r:
        return json.load(r)


def measured_cpu(seconds=100):
    out = subprocess.run([JAVA, "-cp", CP, os.path.join(LAB, "pr13/metrics/LabBrokerMetrics.java"), "localhost:19092", str(seconds)],
                         capture_output=True, text=True, timeout=180).stdout
    acc = {}
    for line in out.splitlines():
        parts = line.split()
        if len(parts) == 7 and parts[1].startswith("b"):
            acc.setdefault(int(parts[1][1:]), []).append(float(parts[6]) * 100)
    return {b: sum(v) / len(v) for b, v in acc.items()}


def main():
    label = sys.argv[1] if len(sys.argv) > 1 else ""
    brokers = get("load?json=true")["brokers"]
    model = {b["Broker"]: b["CpuPct"] for b in brokers}
    cores = {b["Broker"]: b["NumCore"] for b in brokers}
    leaders = {}
    # /partition_load reports the leader's CPU in % of ONE core ("CPU (%_CORES)"); /load in % of the broker.
    for r in get("partition_load?json=true&resource=CPU&entries=1000")["records"]:
        leaders[r["leader"]] = leaders.get(r["leader"], 0.0) + r["cpu"] / cores[r["leader"]]
    meas = measured_cpu()
    print(f"  {label}")
    print("  broker  measured   model  leaders  followers   model/measured  leader share of model")
    tot = [0.0] * 4
    for b in sorted(model):
        m, mo, le = meas.get(b, float("nan")), model[b], leaders.get(b, 0.0)
        tot = [tot[0] + m, tot[1] + mo, tot[2] + le, tot[3] + mo - le]
        print(f"  b{b}     {m:7.2f}  {mo:7.2f}  {le:7.2f}  {mo - le:9.2f}   {mo / m:13.2f}  {le / mo:20.0%}")
    print(f"  all     {tot[0]:7.2f}  {tot[1]:7.2f}  {tot[2]:7.2f}  {tot[3]:9.2f}   {tot[1] / tot[0]:13.2f}  {tot[2] / tot[1]:20.0%}")


if __name__ == "__main__":
    main()
