#!/usr/bin/env python3
"""Check what Cruise Control's disk model says against the cluster it describes.

    ./pr8/check.py              the disk model on :9090 vs Kafka's own log dirs
    ./pr8/check.py --json f     also save everything the report is built from, to f
    ./pr8/check.py --from f     re-render that report later, with no cluster involved

PR #8 is entirely about which disks end up in the cluster model and whose capacity
is counted, so the whole test is: take the capacity config that is actually loaded,
take the log dirs Kafka actually reports, and work out what the broker's DISK
capacity has to be. Then compare. Nothing here is specific to a build -- the same
check prints the base build's overstatement and the PR build's corrected figure.
"""
import json
import subprocess
import sys

CC = "http://localhost:9090/kafkacruisecontrol"
CAP_FILE = {
    "default": "cc/capacity-jbod.json",
    "phantom": "pr8/capacity-phantom.json",
    "tight": "pr8/capacity-tight-b3.json",
    "nod4": "pr8/capacity-no-b3d4.json",
}


def running():
    try:
        side, cap = open("cc/.running-pr8").read().split()
    except (OSError, ValueError):
        return "?", "default"
    return side, cap


def declared(cap_name):
    """{broker id -> {logdir -> MB}} from the capacity config CC has loaded."""
    doc = json.load(open(CAP_FILE[cap_name]))
    out = {}
    for e in doc["brokerCapacities"]:
        out[int(e["brokerId"])] = {k: float(v) for k, v in e["capacity"]["DISK"].items()}
    return out


def kafka_logdirs():
    """{broker id -> {logdir -> (size_mb, failed)}} straight from the brokers."""
    raw = subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka1",
         "/opt/kafka/bin/kafka-log-dirs.sh", "--bootstrap-server", "kafka1:9092", "--describe"],
        capture_output=True, text=True, stdin=subprocess.DEVNULL).stdout.strip().splitlines()
    doc = json.loads(raw[-1])
    out = {}
    for b in doc["brokers"]:
        out[b["broker"]] = {
            ld["logDir"]: (sum(p["size"] for p in ld["partitions"]) / 2 ** 20, bool(ld.get("error")))
            for ld in b["logDirs"]}
    return out


def cc_load():
    raw = subprocess.run(
        ["curl", "-sS", "-m", "30", f"{CC}/load?populate_disk_info=true&json=true"],
        capture_output=True, text=True).stdout
    return json.loads(raw)


def main():
    if "--from" in sys.argv:
        bundle = json.load(open(sys.argv[sys.argv.index("--from") + 1]))
        side, cap, load = bundle["build"], bundle["capacity"], bundle["load"]
        decl = {int(k): v for k, v in bundle["declared"].items()}
        kafka = {int(b): {ld: tuple(v) for ld, v in d.items()} for b, d in bundle["kafka"].items()}
    else:
        side, cap = running()
        decl, kafka, load = declared(cap), kafka_logdirs(), cc_load()
    if "--json" in sys.argv:
        open(sys.argv[sys.argv.index("--json") + 1], "w").write(json.dumps(
            {"build": side, "capacity": cap, "declared": decl, "kafka": kafka, "load": load}, indent=2))

    print(f"build on :9090: {side}      capacity config: {cap} ({CAP_FILE[cap]})")
    print("-" * 94)
    if "brokers" not in load:
        # /load answered with an error instead of a load: on this PR that IS the result.
        print("  /load?populate_disk_info=true did NOT return a load:")
        print("    " + json.dumps(load)[:600] if not isinstance(load, str) else "    " + load[:600])
        return 1
    checks = []
    for b in sorted(load["brokers"], key=lambda x: x["Broker"]):
        bid = b["Broker"]
        d, k = decl.get(bid, {}), kafka.get(bid, {})
        alive = {ld for ld, (_, failed) in k.items() if not failed}
        failed = {ld for ld, (_, failed) in k.items() if failed}
        modelled = dict(b.get("DiskState") or {})

        # What the broker's DISK capacity has to be, by three readings of the config.
        all_declared = sum(d.values())
        counted_alive = sum(mb for ld, mb in d.items() if ld in alive)
        phantom = {ld: mb for ld, mb in d.items() if ld not in k}

        print(f"broker {bid}  state {b['BrokerState']:<10} "
              f"DiskMB {b['DiskMB']:8.1f}   DiskCapacityMB {b['DiskCapacityMB']:8.1f}   "
              f"DiskPct {b['DiskPct']:7.2f}%")
        print(f"          declared in the capacity config {all_declared:8.1f}"
              f"   of which Kafka has, alive {counted_alive:8.1f}"
              + (f"   phantom {sum(phantom.values()):.0f} ({', '.join(sorted(phantom))})" if phantom else ""))
        for ld in sorted(set(d) | set(k) | set(modelled)):
            size, fail = k.get(ld, (None, None))
            row = modelled.get(ld)
            where = [
                "config" if ld in d else "      ",
                ("kafka:FAILED" if fail else "kafka       ") if ld in k else "            ",
                "model" if ld in modelled else "     ",
            ]
            if row is None:
                shown = ""
            elif isinstance(row.get("DiskMB"), str):      # a dead disk: every metric is "DEAD"
                shown = f"DiskMB {row['DiskMB']:>8}  DiskPct {row['DiskPct']:>9}   replicas {row['NumReplicas']}"
            else:
                shown = (f"DiskMB {row['DiskMB']:8.1f}  DiskPct {row['DiskPct']:9.2f}%  "
                         f"replicas {row['NumReplicas']}")
            print(f"    {ld:24} {' '.join(where)}   kafka size "
                  f"{(f'{size:8.1f}' if size is not None else '       -')}   {shown}")
        checks.append((f"broker {bid}: no phantom disk in the model",
                       not [ld for ld in modelled if ld not in k],
                       f"model has {[ld for ld in modelled if ld not in k]}"))
        checks.append((f"broker {bid}: no FAILED log dir counted in DiskCapacityMB",
                       abs(b["DiskCapacityMB"] - counted_alive) < 1.0,
                       f"DiskCapacityMB {b['DiskCapacityMB']:.1f}, alive-only would be {counted_alive:.1f}"
                       f" (all declared: {all_declared:.1f})"))
        if failed:
            print(f"          Kafka reports FAILED: {', '.join(sorted(failed))}")
        if b["DiskPct"] > 100:
            print(f"          NOTE DiskPct {b['DiskPct']:.1f}% > 100%: the offline replicas of a failed "
                  f"disk are still in DiskMB and no longer in DiskCapacityMB")
        print()

    print("-" * 94)
    bad = 0
    for name, ok, detail in checks:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}" + ("" if ok else f"   -- {detail}"))
        bad += not ok
    print(f"\n{len(checks) - bad}/{len(checks)} checks pass")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
