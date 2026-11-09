#!/usr/bin/env python3
"""The AdminClient call ledger -- what PR #25 actually changes.

  ./pr25/rpcs.py offset                      byte offset of logs/adminclient.log now
  ./pr25/rpcs.py count <offset> [--save F]   what was called since that offset
  ./pr25/rpcs.py count <offset> --json
  ./pr25/rpcs.py count <offset> --all        include Cruise Control's other traffic
  ./pr25/rpcs.py count 0 --ledger F          re-count a slice saved by an earlier run
  ./pr25/rpcs.py timeline <offset> [--ledger F]   every config RPC with its offset
                                             in seconds -- this is what shows the
                                             verification BACKOFF SLEEPS

PR #25 replaces one describeConfigs + one incrementalAlterConfigs PER BROKER and
PER TOPIC with one batched call for all brokers and one for all topics. The claim
is a count, so this counts -- from the AdminClient's own TRACE lines, which
pr25/log4j2-rpc.properties routes to logs/adminclient.log. Three line kinds carry
the answer (read off kafka-clients-4.3.1 with javap, then verified against a real
run, because none of them is documented):

  Queueing Call(callName=describeConfigs, ...)      a QUEUED CALL
  Sending <Request>$Builder@... to <node>           a WIRE SEND (again on a retry)
  Call(callName=...) got response <X>Data(...)      the RESPONSE, which names
                                                    every resource in the batch

Why all three. A queued Call is already node-grouped: KafkaAdminClient.nodeFor()
routes a BROKER config resource to that broker, so ONE describeConfigs over three
brokers queues THREE calls, while one over 60 TOPICS queues ONE (topic resources
share a LeastLoadedNode). So the batching win is structurally different on the two
entity types, and a review that counted only "AdminClient method calls" would
overstate the broker half. The response lines settle it from the other side: they
show how many resources actually rode in one request (resourceName='...' per
resource), which is the batch size as Kafka saw it.

Sends are counted separately from calls because a retried call sends twice; and
the per-clientId split matters because Cruise Control runs several AdminClients
(the executor's, the load monitor's) and only one of them is on the throttle path.

Never truncate logs/adminclient.log to get a clean slice -- log4j holds it open
(HARNESS.md). Take an offset before the run and stream from it, which is what
`offset` then `count <offset>` do.
"""
import json
import re
import sys

LAB = __file__.rsplit("/", 2)[0]
LEDGER = f"{LAB}/logs/adminclient.log"

PREFIX = r"^\[(?P<ts>[^\]]+)\] \[AdminClient clientId=(?P<client>[^\]]+)\] "
RE_QUEUE = re.compile(PREFIX + r"Queueing Call\(callName=(?P<name>[A-Za-z0-9_]+)")
# `.+` greedy on purpose: a request builder that overrides toString prints its
# whole Data(...) with spaces in it, so a non-space-only pattern silently matched
# nothing for IncrementalAlterConfigs and the "sent" column read 0. Greedy then
# backtracks to the LAST " to <node> (id: N", which is where the node always is.
RE_SEND = re.compile(PREFIX + r"Sending (?P<req>.+) to \S+ \(id: (?P<node>-?\d+)")
RE_RESP = re.compile(PREFIX + r"Call\(callName=(?P<name>[A-Za-z0-9_]+),.*?\) got response (?P<body>.*)$")
RE_RESOURCE = re.compile(r"resourceName='(?P<n>[^']*)'")

# The calls PR #25 rewrites. Everything else is Cruise Control's ordinary traffic
# (describeLogDirs per progress tick, listPartitionReassignments, metadata) and is
# summarised rather than listed, so the ledger stays honest about how much of the
# traffic the throttle path actually is.
WATCHED = ("describeConfigs", "incrementalAlterConfigs", "listTopics")

# callName -> the wire request it sends. listTopics sends a MetadataRequest, which
# Cruise Control's own metadata refreshes also send, so its "sent" column is not
# attributable and is left blank rather than reported as a number that mixes the two.
REQ_OF = {"describeConfigs": "DescribeConfigsRequest",
          "incrementalAlterConfigs": "IncrementalAlterConfigsRequest",
          "listTopics": None}


def short(req):
    """org.apache.kafka.common.requests.DescribeConfigsRequest$Builder@6d1 ->
    DescribeConfigsRequest;  IncrementalAlterConfigsRequestData(resources=[...]) ->
    IncrementalAlterConfigsRequest.

    Builders that do not override toString print as a class name with an identity
    hash; the ones that do print their whole Data(...). Cut at the first '(' or '$'
    BEFORE splitting on dots -- a Data string contains dotted config names
    ("leader.replication.throttled.rate"), and splitting on the last dot first
    returned a fragment of the payload, which is how the sent column read 0 for
    IncrementalAlterConfigs on the first pass.
    """
    head = re.split(r"[($]", req, maxsplit=1)[0].strip()
    head = head.rsplit(".", 1)[-1]
    return re.sub(r"Data$", "", head)


def offset():
    try:
        with open(LEDGER, "rb") as f:
            f.seek(0, 2)
            return f.tell()
    except FileNotFoundError:
        return 0


def slice_from(off, path=None):
    try:
        with open(path or LEDGER, "rb") as f:
            f.seek(int(off))
            return f.read().decode("utf-8", "replace").splitlines()
    except FileNotFoundError:
        return []


def tally(lines):
    out = dict(calls={}, sends={}, responses={}, resources={}, batches={},
               clients={}, first=None, last=None, lines=len(lines))
    for line in lines:
        m = RE_QUEUE.match(line)
        if m:
            name = m.group("name")
            out["calls"][name] = out["calls"].get(name, 0) + 1
            out["clients"].setdefault(name, {})
            out["clients"][name][m.group("client")] = out["clients"][name].get(m.group("client"), 0) + 1
            out["first"] = out["first"] or m.group("ts")
            out["last"] = m.group("ts")
            continue
        m = RE_SEND.match(line)
        if m:
            req = short(m.group("req"))
            out["sends"][req] = out["sends"].get(req, 0) + 1
            out["first"] = out["first"] or m.group("ts")
            out["last"] = m.group("ts")
            continue
        m = RE_RESP.match(line)
        if m:
            name = m.group("name")
            out["responses"][name] = out["responses"].get(name, 0) + 1
            n = len(RE_RESOURCE.findall(m.group("body")))
            if n:
                out["resources"][name] = out["resources"].get(name, 0) + n
                out["batches"].setdefault(name, []).append(n)
            out["last"] = m.group("ts")
    return out


def timeline(lines):
    """Every config RPC, as seconds since the first one.

    The gaps are the finding. Kafka 3.7.2 does not make a config write visible to
    describeConfigs straight away, so the verification loop's first read often
    fails and then sleeps -- and that first sleep is scale x base = 5s x 2 = 10s
    (CruiseControlMetricsUtils.retry). A 10.0s gap in this column is one such
    sleep. The PR pays it once per PHASE (all brokers, then all topics); the base
    build pays it once per ENTITY, serialized.
    """
    import datetime

    def p(ts):
        return datetime.datetime.strptime(ts, "%Y-%m-%d %H:%M:%S,%f")

    rows = []
    for line in lines:
        for rx, kind in ((RE_QUEUE, "CALL"), (RE_SEND, "SEND"), (RE_RESP, "RESP")):
            m = rx.match(line)
            if not m:
                continue
            name = short(m.group("req")) if kind == "SEND" else m.group("name")
            if "onfig" not in name:
                break
            rows.append((p(m.group("ts")), m.group("client"), kind, name,
                         line.count("resourceName=")))
            break
    if not rows:
        print("  no config RPCs in this slice")
        return
    t0 = rows[0][0]
    prev = 0.0
    for ts, client, kind, name, res in rows:
        d = (ts - t0).total_seconds()
        gap = d - prev
        mark = f"   <-- {gap:.1f}s gap" if gap >= 2 else ""
        print(f"  +{d:8.3f}s {client:<15} {kind:<5} {name:<32} resources={res}{mark}")
        prev = d
    print(f"  total {rows[-1][0] - rows[0][0]}, {len(rows)} config RPC lines")


def report(t, show_all=False):
    print(f"  ledger slice: {t['lines']} lines  {t['first'] or '-'} .. {t['last'] or '-'}")
    names = [n for n in WATCHED if n in t["calls"] or n in t["responses"]]
    if not names:
        print("    no describeConfigs / incrementalAlterConfigs / listTopics at all")
    hdr = f"    {'call':<24}{'queued':>7}{'sent':>6}{'resources':>11}{'max/req':>9}"
    if names:
        print(hdr)
    for n in names:
        b = t["batches"].get(n, [])
        req = REQ_OF.get(n)
        sent = f"{t['sends'].get(req, 0):>6}" if req else f"{'-':>6}"
        print(f"    {n:<24}{t['calls'].get(n, 0):>7}{sent}"
              f"{t['resources'].get(n, 0):>11}{(max(b) if b else 0):>9}")
    for n in names:
        by = t["clients"].get(n, {})
        if len(by) > 1:
            print(f"      {n} by client: " + ", ".join(f"{c}={v}" for c, v in sorted(by.items())))
    other = {k: v for k, v in t["calls"].items() if k not in WATCHED}
    if other:
        if show_all:
            print("    other Cruise Control calls:")
            for k in sorted(other, key=lambda x: -other[x]):
                print(f"      {k:<30}{other[k]:>6}")
        else:
            print(f"    other Cruise Control calls: {sum(other.values())} "
                  f"({', '.join(f'{k}x{v}' for k, v in sorted(other.items(), key=lambda kv: -kv[1])[:4])})")
    sends = sorted(t["sends"].items(), key=lambda kv: -kv[1])
    if not show_all:
        sends = [(k, v) for k, v in sends if "Config" in k]
    print("    wire sends: " + (", ".join(f"{k}={v}" for k, v in sends) or "(none)"))


def main():
    args = sys.argv[1:]
    if not args or args[0] == "offset":
        print(offset())
        return 0
    if args[0] not in ("count", "timeline"):
        print(__doc__)
        return 2
    off = int(args[1]) if len(args) > 1 and args[1].isdigit() else 0
    path = args[args.index("--ledger") + 1] if "--ledger" in args else None
    lines = slice_from(off, path)
    if "--save" in args:
        with open(args[args.index("--save") + 1], "w") as f:
            f.write("\n".join(lines) + "\n")
    if args[0] == "timeline":
        timeline(lines)
        return 0
    t = tally(lines)
    if "--json" in args:
        print(json.dumps(t, indent=2, sort_keys=True))
        return 0
    report(t, "--all" in args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
